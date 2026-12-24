import os
import socket
import platform
import boto3
import psycopg2
from dotenv import load_dotenv

load_dotenv()

def require_env(name):
    value = os.getenv(name)
    if not value:
        raise RuntimeError(f"Required environment variable {name} is not set")
    return value

def get_spark_hostname():
    if platform.system() == "Windows":
        return "127.0.0.1"
    return socket.gethostname()

def get_minio():
    return boto3.client(
        's3',
        endpoint_url=require_env('MINIO_ENDPOINT'),
        aws_access_key_id=require_env('MINIO_ACCESS_KEY'),
        aws_secret_access_key=require_env('MINIO_SECRET_KEY'),
        region_name='us-east-1'
    )

def get_pg():
    return psycopg2.connect(
        host=require_env('POSTGRES_HOST'),
        port=require_env('POSTGRES_PORT'),
        dbname=require_env('POSTGRES_DB'),
        user=require_env('POSTGRES_USER'),
        password=require_env('POSTGRES_PASSWORD')
    )