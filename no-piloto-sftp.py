from awsglue.utils import getResolvedOptions
from datetime import datetime, timedelta
import unicodedata
import paramiko
import logging
import shutil
import boto3
import json
import pytz
import sys
import os
import re

logger = logging.getLogger(name='SFTP')
logger.setLevel(logging.INFO)
handler = logging.StreamHandler(sys.stdout)
handler.setLevel(logging.INFO)
formatter = logging.Formatter('%(asctime)s - %(name)s - %(levelname)s - %(message)s')
handler.setFormatter(formatter)
logger.addHandler(handler)


def sanitize_name(name):
    """Sanitiza el nombre de archivo o carpeta."""
    # Eliminar acentos
    name = ''.join(c for c in unicodedata.normalize('NFD', name)
                   if unicodedata.category(c) != 'Mn')
    # Reemplazar caracteres especiales y espacios
    name = re.sub(r'[^a-zA-Z0-9_.-]', '_', name)
    # Convertir a minúsculas
    return name.lower()


def get_secret(secret_name):
    """Get credentials from AWS Secrets Manager"""
    try:
        session = boto3.session.Session()
        client = session.client('secretsmanager', region_name="us-east-2")
        secret_value = client.get_secret_value(
            SecretId=secret_name
        )
        return json.loads(secret_value['SecretString'])
    except Exception as e:
        logger.info(f"Error getting secret: {e}")
        raise


def get_config(table_name, key, value):
    """Get configuration from DynamoDB"""
    try:
        dynamodb = boto3.resource('dynamodb', region_name='us-east-2')
        table = dynamodb.Table(table_name)
        response = table.get_item(
            Key={
                key: value
            }
        )
        return response['Item']
    except Exception as e:
        logger.info(f"Error getting config: {e}")
        raise


def send_message(topic_arn, subject, message):
    sns_client = boto3.client('sns')
    sns_client.publish(TopicArn=topic_arn, Subject=subject, Message=message)


def upload_to_s3(local_path, bucket_name, s3_key):
    """Upload downloaded files to S3"""
    try:
        s3_client = boto3.client('s3')
        s3_client.upload_file(local_path, bucket_name, s3_key)
        # pending multipart for large files...
        # Remove local file after successful upload
        os.remove(local_path)

    except Exception as e:
        logger.info(f"Error uploading to S3: {e}")
        raise


def execute_remote_command(ssh, command):
    """Execute a command on the remote server and return the output"""
    try:
        _, stdout, stderr = ssh.exec_command(command)
        output_bytes = stdout.read()
        errors_bytes = stderr.read()

        # windows = [b'\xa1', b'\xa0', b'\x82', b'\xa2', b'\xa3', b'\xf8']  # í, á, é, ó, ú °---- Windows (cp850)
        # utf = [b'\xc3\xad', b'\xc3\xa1', b'\xc3\xa9', b'\xc3\xb3', b'\xc3\xba', b'\xc2\xb0']  # í, á, é, ó, ú °---- utf-8

        try:
            output = output_bytes.decode()
        except Exception as e:
            # for w, u in zip(windows, utf):
            #     output_bytes = output_bytes.replace(w, u)
            output = output_bytes.decode('cp850')

        try:
            errors = errors_bytes.decode()
        except Exception as e:
            # for w, u in zip(windows, utf):
            #     errors_bytes = errors_bytes.replace(w, u)
            errors = errors_bytes.decode('cp850')

        if errors:
            logger.info(f"Command errors: {errors}")

        return output.strip()

    except Exception as e:
        logger.info(f"Error executing command: {str(e)}")
        raise


def list_newer_files_windows(ssh, remote_path, start_date):
    """
    List files newer than start_date using Windows commands

    Args:
        ssh: SSH client connection
        remote_path: Remote directory path
        start_date: Date string in format DD-MM-YYYY
    """
    try:
        # Convert date format for Windows forfiles command (DD-MM-YYYY)
        date_obj = datetime.strptime(start_date, '%d-%m-%Y')
        windows_date = date_obj.strftime('%d-%m-%Y')

        # Construct the Windows command
        # command = f'forfiles /P "{remote_path}" /S /D +{windows_date} /C "cmd /c echo @path @fdate @ftime"'
        command = f'forfiles /P "{remote_path}" /S /D +{windows_date} /C "cmd /c if @isdir==FALSE echo @path @fdate @ftime"'

        # Execute the command
        logger.info(f"List files newer than start_date using Windows commands {command} ")
        output = execute_remote_command(ssh, command)

        # Process the output
        logger.info('Processing list of retrieved files')
        files = []
        for line in output.splitlines():
            if line.strip():
                try:
                    # Parse the output line
                    parts = line.strip().split()
                    if len(parts) >= 3:
                        file_path = ' '.join(parts[:-2]).strip('"')  # Path might contain spaces
                        file_date = parts[-2]
                        file_time = parts[-1]

                        # logger.info(file_path)

                        # check if path is a folder
                        # is_file_command = f'if exist "{file_path}\\*" (echo folder) else (echo file)'
                        # is_file_output = execute_remote_command(ssh, is_file_command)
                        # if 'file' in is_file_output:

                        files.append({
                            'path': file_path,
                            'filename': file_path.split("\\")[-1],
                            'date': file_date,
                            'time': file_time
                        })

                except Exception as e:
                    logger.warning(f"Could not parse line: {line}. Error: {str(e)}")
                    continue

        return files

    except Exception as e:
        logger.error(f"Error listing files: {str(e)}")
        raise


def folder_exists(ssh: paramiko.SSHClient, remote_path: str) -> bool:
    try:
        command = f'if exist "{remote_path}" (echo true) else (echo false)'
        logger.info(f'checking if folder "{remote_path}" exists using command: {command}')
        _, stdout, stderr = ssh.exec_command(command)
        output = stdout.read().decode()
        errors = stderr.read().decode()

        logger.info(f'exist output: {output}')
        if errors:
            logger.info(f'exist error: {errors}')

        return 'true' in output and errors == ''
    except Exception as e:
        logger.info(f"Error executing command: {str(e)}")
        return False


def process_sftp_directories(ssh, config, sftp, temp_base_path, failure_topic_arn, start_date=None):
    """Process each SFTP directory based on mappings"""
    s3_folder = config['s3_folder']
    mappings = config["directories"]
    for mapping in mappings:
        sftp_path = mapping['sftp_path']
        local_dir = mapping['local_path']
        s3_prefix = local_dir
        s3_bucket = mapping['s3_bucket']

        logger.info(f"Processing directory: {sftp_path}")

        # Create temporary directory for this mapping
        temp_download_path = os.path.join(temp_base_path, local_dir)
        os.makedirs(temp_download_path, exist_ok=True)

        try:
            # Check if folder exists
            if folder_exists(ssh, sftp_path) is False:
                message = f'Error en Servidor SFTP: directorio remoto {sftp_path} no existe'
                send_message(failure_topic_arn, 'SFTP Folder not Found', message)
                logger.info(message)
                continue

            # List newer files
            newer_files = list_newer_files_windows(ssh=ssh, remote_path=sftp_path, start_date=start_date)
            # Process the results
            logger.info(f"Found {len(newer_files)} newer files in {sftp_path}")

            # Download and process each newer file
            for file_info in newer_files:
                try:
                    logger.info(f"File: {file_info['path']}")
                    logger.info(f"Date: {file_info['date']} {file_info['time']}")
                    logger.info("-" * 50)

                    # Processing SFTP Path and Local Path
                    remote_file_path = file_info['path'].replace('\\', '/')
                    remote_file_path = remote_file_path.replace('e:/ftp/', './')
                    sanitized_file_path = '/'.join([sanitize_name(sub_path) for sub_path in remote_file_path.split('/')[3:]])
                    local_file_path = os.path.join(temp_download_path, sanitized_file_path.replace('/', '_'))
                    s3_file_path = os.path.join(s3_folder, s3_prefix, sanitized_file_path)

                    logger.info(f"Downloading: {file_info['path']}")
                    logger.info(f"SFTP Path: {remote_file_path}")
                    logger.info(f"to local: {local_file_path}")

                    # Download file
                    sftp.stat(remote_file_path)
                    sftp.get(remote_file_path, local_file_path)

                    # Uploading to s3
                    logger.info(f"Uploading to S3: s3://{s3_bucket}/{s3_file_path}")
                    upload_to_s3(local_file_path, s3_bucket, s3_file_path)
                    logger.info(f"Successfully uploaded {file_info['path']} to s3://{s3_bucket}/{s3_file_path}")
                except Exception as e:
                    logger.info(f"Path: {file_info['path']} cant be download, Error: {str(e)}")

        except Exception as e:
            logger.info(f"Error processing directory {sftp_path}: {str(e)}")
            continue
        finally:
            # Cleanup temporary directory
            if os.path.exists(temp_download_path):
                shutil.rmtree(temp_download_path, ignore_errors=True)


def get_args(required_keys):
    resolved_options = {}
    for key in required_keys:
        if (f'--{key}' in sys.argv):
            resolved_options[key] = getResolvedOptions(sys.argv, [key])[key]
        else:
            logger.info(f"Warning: Key '{key}' not found")
            resolved_options[key] = None

    return resolved_options


def main():
    args = get_args(['FAILURE_TOPIC_ARN', 'DYNAMO_TABLE', 'DYNAMO_TABLE_PK', 'DYNAMO_TABLE_PK_VALUE', 'TYPE_OF_EXECUTION'])

    failure_topic_arn = args['FAILURE_TOPIC_ARN']
    table_name = args['DYNAMO_TABLE']
    primary_key = args['DYNAMO_TABLE_PK']
    value = args['DYNAMO_TABLE_PK_VALUE']
    type_of_execution = args['TYPE_OF_EXECUTION']

    # Get configuration
    config = get_config(table_name, primary_key, value)
    secrets = get_secret(config['secretName'])
    logger.info(f"Configuration retrieved successfully")

    if type_of_execution == 'daily':
        tz = pytz.timezone("America/Santiago")
        start_date = (datetime.now(tz) - timedelta(days=1)).strftime('%d-%m-%Y')
        logger.info(f"daily execution, using date: {start_date}")
    elif type_of_execution == 'full':
        start_date = config['start_date']
        logger.info(f"full execution, using date: {start_date}")
    else:
        raise Exception(f"Type of Execution valid options: ['full', 'daily']")

    # Use /tmp for temporary storage in Glue job
    temp_base_path = "/tmp/sftp_downloads"
    os.makedirs(temp_base_path, exist_ok=True)

    logger.info(f"Starting SFTP Process")
    logger.info(f"Local download path: {temp_base_path}")

    try:
        # Configurar cliente SSH
        ssh = paramiko.SSHClient()
        ssh.set_missing_host_key_policy(paramiko.AutoAddPolicy())
        # ssh.set_missing_host_key_policy(paramiko.RejectPolicy()) # import paramiko

        # Conectar al servidor
        logger.info(f"trying {secrets['SFTP_HOST']}...")

        ssh.connect(secrets["SFTP_HOST"], port=secrets["SFTP_PORT"], username=secrets["SFTP_USER"], password=secrets["SFTP_PASSWORD"], timeout=30)

        # Process directories
        with ssh.open_sftp() as sftp:
            process_sftp_directories(
                ssh,
                config,
                sftp=sftp,
                failure_topic_arn=failure_topic_arn,
                temp_base_path=temp_base_path,
                start_date=start_date
            )

    except Exception as e:
        logger.info(f'SFTP Connection Error: {str(e)}')
        message = f"No se pudo establecer conection con el servidor SFTP\n {secrets['SFTP_HOST']}:{secrets['SFTP_PORT']}\n Error: {str(e)}"
        send_message(failure_topic_arn, 'SFTP Connection Error', message)
    finally:
        ssh.close()

    logger.info(f"SFTP Process Completed")


if __name__ == "__main__":
    main()
