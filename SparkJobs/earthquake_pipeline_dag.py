from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime, timedelta

default_args = {
    'owner': 'data-engineer',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

dag = DAG(
    'earthquake_data_pipeline',
    default_args=default_args,
    description='Pipeline de traitement des données sismiques',
    schedule_interval='0 */2 * * *',
    catchup=False,
    tags=['earthquake', 'spark', 'kafka', 'minio'],
)

# Task 1: Ingestion
ingest_earthquakes = BashOperator(
    task_id='ingest_earthquakes',
    bash_command="""
    POD_NAME=$(kubectl get pods -n default -l app=python-producer -o jsonpath='{.items[0].metadata.name}')
    kubectl exec -n default $POD_NAME -- python /app/ingest_earthquakes.py
    """,
    dag=dag,
)

# Task 2: Kafka to MinIO (SANS -it)
kafka_to_minio = BashOperator(
    task_id='kafka_to_minio_raw',
    bash_command="""
    POD_NAME=$(kubectl get pods -n spark -l app=spark-client -o jsonpath='{.items[0].metadata.name}') 
    kubectl exec -n spark $POD_NAME -- bash -c "
    spark-submit \
      --master local[*] \
      --driver-class-path '/data/kafka-jars/*' \
      --conf spark.executor.extraClassPath='/data/kafka-jars/*' \
      --conf spark.driver.extraClassPath='/data/kafka-jars/*' \
      --conf spark.hadoop.fs.s3a.endpoint=http://minio.minio.svc.cluster.local:9000 \
      --conf spark.hadoop.fs.s3a.access.key=minioadmin \
      --conf spark.hadoop.fs.s3a.secret.key=minioadmin \
      --conf spark.hadoop.fs.s3a.path.style.access=true \
      --conf spark.hadoop.fs.s3a.impl=org.apache.hadoop.fs.s3a.S3AFileSystem \
      /data/kafka_to_minio.py
    "
    """,
    dag=dag,
)

# Task 3: Raw to Bronze
raw_to_bronze = BashOperator(
    task_id='raw_to_bronze',
    bash_command="""
    POD_NAME=$(kubectl get pods -n spark -l app=spark-client -o jsonpath='{.items[0].metadata.name}') 
    kubectl exec -n spark $POD_NAME -- bash -c "
    spark-submit \
      --master local[*] \
      --driver-class-path '/data/delta-jars/*' \
      --conf spark.executor.extraClassPath=/data/delta-jars/* \
      --conf spark.driver.extraClassPath=/data/delta-jars/* \
      --conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension \
      --conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog \
      --conf spark.hadoop.fs.s3a.endpoint=http://minio.minio.svc.cluster.local:9000 \
      --conf spark.hadoop.fs.s3a.access.key=minioadmin \
      --conf spark.hadoop.fs.s3a.secret.key=minioadmin \
      --conf spark.hadoop.fs.s3a.path.style.access=true \
      --conf spark.hadoop.fs.s3a.impl=org.apache.hadoop.fs.s3a.S3AFileSystem \
      /data/raw_to_bronze.py
    "
    """,
    dag=dag,
)

# Task 4: Bronze to Silver
bronze_to_silver = BashOperator(
    task_id='bronze_to_silver',
    bash_command="""
    POD_NAME=$(kubectl get pods -n spark -l app=spark-client -o jsonpath='{.items[0].metadata.name}') 
    kubectl exec -n spark $POD_NAME -- bash -c "
    spark-submit \
      --master local[*] \
      --driver-class-path '/data/delta-jars/*' \
      --conf spark.executor.extraClassPath=/data/delta-jars/* \
      --conf spark.driver.extraClassPath=/data/delta-jars/* \
      --conf spark.hadoop.fs.s3a.endpoint=http://minio.minio.svc.cluster.local:9000 \
      --conf spark.hadoop.fs.s3a.access.key=minioadmin \
      --conf spark.hadoop.fs.s3a.secret.key=minioadmin \
      --conf spark.hadoop.fs.s3a.path.style.access=true \
      --conf spark.hadoop.fs.s3a.impl=org.apache.hadoop.fs.s3a.S3AFileSystem \
      /data/bronze_to_silver.py
    "
    """,
    dag=dag,
)

# Task 5: Silver to Gold
silver_to_gold = BashOperator(
    task_id='silver_to_gold',
    bash_command="""
    POD_NAME=$(kubectl get pods -n spark -l app=spark-client -o jsonpath='{.items[0].metadata.name}') 
    kubectl exec -n spark $POD_NAME -- bash -c "
    spark-submit \
      --master local[*] \
      --driver-class-path '/data/delta-jars/*' \
      --conf spark.executor.extraClassPath=/data/delta-jars/* \
      --conf spark.driver.extraClassPath=/data/delta-jars/* \
      --conf spark.hadoop.fs.s3a.endpoint=http://minio.minio.svc.cluster.local:9000 \
      --conf spark.hadoop.fs.s3a.access.key=minioadmin \
      --conf spark.hadoop.fs.s3a.secret.key=minioadmin \
      --conf spark.hadoop.fs.s3a.path.style.access=true \
      --conf spark.hadoop.fs.s3a.impl=org.apache.hadoop.fs.s3a.S3AFileSystem \
      /data/silver_to_gold.py \
        --silver-path s3a://silver/earthquakes \
        --gold-fact s3a://gold/earthquakes_fact
    "
    """,
    dag=dag,
)

ingest_earthquakes >> kafka_to_minio >> raw_to_bronze >> bronze_to_silver >> silver_to_gold