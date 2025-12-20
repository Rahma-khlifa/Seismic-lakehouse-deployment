from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, current_timestamp
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, IntegerType
import json
import os
import logging

# ───────────────────────────────────────────────────────────────
# Configurer le logging
# ───────────────────────────────────────────────────────────────
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("Kafka-to-MinIO")

# ───────────────────────────────────────────────────────────────
# 1) CONFIG SPARK / DELTA / MINIO / KAFKA
# ───────────────────────────────────────────────────────────────
spark = (
    SparkSession.builder
    .appName("Kafka-to-MinIO-CSV")
    # MinIO S3A config
    .config("spark.hadoop.fs.s3a.endpoint", "http://minio.minio.svc.cluster.local:9000")
    .config("spark.hadoop.fs.s3a.access.key", "minioadmin")
    .config("spark.hadoop.fs.s3a.secret.key", "minioadmin")
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
    .getOrCreate()
)

logger.info("✔️ SparkSession créée avec MinIO et Kafka")

# ───────────────────────────────────────────────────────────────
# 2) CONFIGURATION KAFKA
# ───────────────────────────────────────────────────────────────
# Utiliser tous les brokers (headless service) — broker-0, broker-1 et broker-2
kafka_bootstrap_servers = "kafka-broker-0.kafka-broker-headless.kafka.svc.cluster.local:9092,kafka-broker-1.kafka-broker-headless.kafka.svc.cluster.local:9092,kafka-broker-2.kafka-broker-headless.kafka.svc.cluster.local:9092"
kafka_topic = "source-data"

# Offset file (S3A) to store last-read offsets (you can create s3a://offset/ and the path below)
OFFSET_FILE = "s3a://offset/kafka_offsets/current.json"

logger.info(f"📡 Connexion à Kafka: {kafka_bootstrap_servers}")
logger.info(f"📥 Topic: {kafka_topic}")

# ───────────────────────────────────────────────────────────────
# 3) LECTURE DES DONNÉES DEPUIS KAFKA
# ───────────────────────────────────────────────────────────────
# Lire depuis Kafka (batch - uniquement les nouveaux messages)
def _read_offsets(spark, path):
    # Read whole text from path (works if file exists). Returns dict or None.
    try:
        r = spark.sparkContext.wholeTextFiles(path)
        arr = r.collect()
        if not arr:
            return None
        return json.loads(arr[0][1])
    except Exception:
        return None


def _write_offsets(spark, path, obj):
    # Write JSON to the given S3A path (overwrite)
    jvm = spark._jvm
    conf = spark._jsc.hadoopConfiguration()
    uri = jvm.java.net.URI.create(path)
    fs = jvm.org.apache.hadoop.fs.FileSystem.get(uri, conf)
    p = jvm.org.apache.hadoop.fs.Path(path)
    if fs.exists(p):
        fs.delete(p, True)
    out = fs.create(p)
    s = json.dumps(obj)
    out.write(bytearray(s.encode('utf-8')))
    out.close()


# Determine starting offsets (allow forcing earliest via env var)
stored = _read_offsets(spark, OFFSET_FILE)
FORCE_EARLIEST = os.environ.get('FORCE_EARLIEST', 'false').lower() in ('1', 'true', 'yes')
if FORCE_EARLIEST:
    starting_option = 'earliest'
else:
    starting_option = json.dumps(stored) if stored else 'earliest'

# Read from Kafka (batch) using stored offsets if present, ending at latest
df_kafka = (
    spark.read
    .format('kafka')
    .option('kafka.bootstrap.servers', kafka_bootstrap_servers)
    .option('subscribe', kafka_topic)
    .option('startingOffsets', starting_option)
    .option('endingOffsets', 'latest')
    .load()
)

logger.info("✔️ Données Kafka lues")

# ───────────────────────────────────────────────────────────────
# 4) TRANSFORMATION DES DONNÉES
# ───────────────────────────────────────────────────────────────
# Kafka renvoie : key, value, topic, partition, offset, timestamp, timestampType

# Convertir la valeur (bytes) en string
df_processed = df_kafka.selectExpr(
    "CAST(key AS STRING) as message_key",
    "CAST(value AS STRING) as message_value",
    "topic",
    "partition",
    "offset",
    "timestamp as kafka_timestamp"
)

# Ajouter un timestamp de traitement
df_processed = df_processed.withColumn("processing_timestamp", current_timestamp())

logger.info("✔️ Données transformées")
df_processed.show(5, truncate=False)

# Afficher le nombre de messages
message_count = df_processed.count()
logger.info(f"📊 Nombre de messages lus depuis Kafka: {message_count:,}")

# ───────────────────────────────────────────────────────────────
# 5) ÉCRITURE DANS MINIO (CSV)
# ───────────────────────────────────────────────────────────────
csv_path = "s3a://raw/"

logger.info(f"📤 Écriture des données dans MinIO en format CSV: {csv_path}")

try:
    # Regrouper en une seule partition pour avoir un seul fichier CSV
    # Écrire en mode append (ajouter aux données existantes)
    # Write in parallel to MinIO to avoid single-file bottleneck. Adjust repartition count as needed.
    df_processed.repartition(10).write \
        .format('csv') \
        .option('header', 'true') \
        .mode('append') \
        .save(csv_path)
    
    logger.info("✔️ Écriture réussie dans MinIO!")
except Exception as e:
    logger.error(f"❌ Erreur lors de l'écriture: {e}")
    raise e

# After successful write, record max offsets so next run can start after them
try:
    if message_count > 0:
        max_offsets = df_processed.groupBy('partition').max('offset').collect()
        offsets_map = {str(r['partition']): int(r['max(offset)']) + 1 for r in max_offsets}
        offsets_json = {kafka_topic: offsets_map}
        _write_offsets(spark, OFFSET_FILE, offsets_json)
        logger.info(f"✔️ Wrote offsets to {OFFSET_FILE}: {offsets_json}")
except Exception as e:
    logger.warning(f"Could not write offsets file: {e}")

# ───────────────────────────────────────────────────────────────
# 6) VÉRIFICATION
# ───────────────────────────────────────────────────────────────
logger.info("📥 Vérification des données écrites...")

df_verify = spark.read.format("csv").option("header", "true").load(csv_path)
total_rows = df_verify.count()

logger.info(f"✔️ Total de lignes en CSV: {total_rows:,}")
df_verify.show(5, truncate=False)

logger.info("🎉 PIPELINE KAFKA → MINIO (CSV) TERMINÉ AVEC SUCCÈS!")

spark.stop()
logger.info("✔️ SparkSession arrêtée")
