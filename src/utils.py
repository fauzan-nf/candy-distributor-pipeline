import os
import socket
import platform
import boto3
import psycopg2
from dotenv import load_dotenv

load_dotenv()

def get_spark_hostname():
    if platform.system() == "Windows":
        return "127.0.0.1"
    return socket.gethostname()

def get_minio():
    return boto3.client(
        's3',
        endpoint_url=os.getenv('MINIO_ENDPOINT', 'http://localhost:9000'),
        aws_access_key_id=os.getenv('MINIO_ACCESS_KEY', 'minioadmin'),
        aws_secret_access_key=os.getenv('MINIO_SECRET_KEY', 'minioadmin'),
        region_name='us-east-1'
    )

def get_pg():
    return psycopg2.connect(
        host=os.getenv('POSTGRES_HOST', 'localhost'),
        port=os.getenv('POSTGRES_PORT', '5435'),
        dbname=os.getenv('POSTGRES_DB', 'candy_db'),
        user=os.getenv('POSTGRES_USER', 'candy'),
        password=os.getenv('POSTGRES_PASSWORD', 'candy')
    )