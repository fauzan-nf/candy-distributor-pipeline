from datetime import datetime
from airflow import DAG
from airflow.operators.bash import BashOperator

default_args = {
    "owner": "candy_team",
    "depends_on_past": False,
    "retries": 1,
}

with DAG(
    dag_id="candy_distributor_pipeline",
    description="Pipeline ETL Candy Distributor: Extract -> Transform -> Load -> Checks",
    default_args=default_args,
    start_date=datetime(2025, 12, 15),
    schedule_interval="@daily",
    catchup=False,
    tags=["candy", "etl"],
) as dag:

    extract = BashOperator(
        task_id="extract",
        bash_command=("export MINIO_ENDPOINT=http://minio:9000 && "
                      "cd /opt/airflow/project && python -m src.extract"
        )
    )

    transform = BashOperator(
        task_id="transform",
        bash_command=(
            "export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64 && "
            "export SPARK_LOCAL_HOSTNAME=$(hostname) && "
            "export POSTGRES_HOST=candy_pg && "
            "export MINIO_ENDPOINT=http://minio:9000 && "
            "cd /opt/airflow/project && python -m src.transform"
        )
    )

    load = BashOperator(
        task_id="load",
        bash_command=(
            "export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64 && "
            "export SPARK_LOCAL_HOSTNAME=$(hostname) && "
            "export POSTGRES_HOST=candy_pg && "
            "export POSTGRES_PORT=5432 && "
            "export MINIO_ENDPOINT=http://minio:9000 && "
            "cd /opt/airflow/project && python -m src.load"
        )
    )

    checks = BashOperator(
        task_id="checks",
        bash_command=(
            "export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64 && "
            "export POSTGRES_HOST=candy_pg && "
            "export POSTGRES_PORT=5432 && "
            "export MINIO_ENDPOINT=http://minio:9000 && "
            "cd /opt/airflow/project && python -m src.checks"
        )
    )

    extract >> transform >> load >> checks