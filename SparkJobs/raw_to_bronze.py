from pyspark.sql import SparkSession
from pyspark.sql.functions import col, to_timestamp, current_timestamp, from_json
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, IntegerType, TimestampType
import logging

# ───────────────────────────────────────────────────────────────
# Configurer le logging
# ───────────────────────────────────────────────────────────────
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("Raw-to-Bronze")

# ───────────────────────────────────────────────────────────────
# 1) CONFIG SPARK / DELTA / MINIO
# ───────────────────────────────────────────────────────────────
spark = (
    SparkSession.builder
    .appName("Raw-to-Bronze-DeltaLake")
    .master("local[4]")  # 4 threads de traitement en parallèle
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    # MinIO S3A config
    .config("spark.hadoop.fs.s3a.endpoint", "http://minio.minio.svc.cluster.local:9000")
    .config("spark.hadoop.fs.s3a.access.key", "minioadmin")
    .config("spark.hadoop.fs.s3a.secret.key", "minioadmin")
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
    .getOrCreate()
)

logger.info("✔️ SparkSession créée avec Delta Lake et MinIO")

# ───────────────────────────────────────────────────────────────
# 2) LECTURE DES DONNÉES CSV DEPUIS RAW
# ───────────────────────────────────────────────────────────────
raw_path = "s3a://raw/*.csv"  # Lire uniquement les fichiers CSV à la racine

logger.info(f"📖 Lecture des fichiers CSV depuis: {raw_path}")

try:
    df_raw = spark.read \
        .format("csv") \
        .option("header", "true") \
        .option("inferSchema", "false")  \
        .load(raw_path)
    
    logger.info(f"✔️ Données brutes lues avec succès")
    logger.info(f"📊 Nombre de lignes: {df_raw.count():,}")
    logger.info(f"📋 Colonnes: {df_raw.columns}")
    
    # Afficher un échantillon
    df_raw.show(5, truncate=False)
    
except Exception as e:
    logger.error(f"❌ Erreur lors de la lecture des données brutes: {e}")
    raise e

# ───────────────────────────────────────────────────────────────
# 3) TRANSFORMATIONS POUR LA COUCHE BRONZE
# ───────────────────────────────────────────────────────────────
logger.info("🔄 Application des transformations Bronze...")

# Filtrer les lignes avec message_value null (rien à parser)
initial_count = df_raw.count()
df_non_null = df_raw.filter(col("message_value").isNotNull())
final_count = df_non_null.count()

if initial_count > final_count:
    logger.info(f"⚠️  {initial_count - final_count} lignes avec message_value null ont été filtrées")

logger.info("✔️ Lignes filtrées, parsing du JSON...")

# Schéma du JSON contenu dans la colonne message_value
json_schema = StructType([
    StructField("place", StringType(), True),
    StructField("significance", IntegerType(), True),
    StructField("data_type", StringType(), True),
    StructField("magnitude", DoubleType(), True),
    StructField("state", StringType(), True),
    StructField("longitude", DoubleType(), True),
    StructField("latitude", DoubleType(), True),
    StructField("depth", DoubleType(), True),
    StructField("datee", StringType(), True),
    StructField("country", StringType(), True),
    StructField("continent", StringType(), True),
    StructField("tectonic_plate", StringType(), True),
    StructField("id", IntegerType(), True),
    StructField("tsunami", IntegerType(), True),
])

# Parser le JSON et extraire les colonnes métier séparées
df_parsed = df_non_null.withColumn("json", from_json(col("message_value"), json_schema))

from pyspark.sql.functions import year as year_fn, month as month_fn

df_bronze = df_parsed.select(
    col("json.place").alias("place"),
    col("json.significance").alias("significance"),
    col("json.data_type").alias("data_type"),
    col("json.magnitude").alias("magnitude"),
    col("json.state").alias("state"),
    col("json.longitude").alias("longitude"),
    col("json.latitude").alias("latitude"),
    col("json.depth").alias("depth"),
    col("json.datee").alias("datee"),
    col("json.country").alias("country"),
    col("json.continent").alias("continent"),
    col("json.tectonic_plate").alias("tectonic_plate"),
    col("json.id").alias("id"),
    col("json.tsunami").alias("tsunami"),
    current_timestamp().alias("bronze_timestamp"),
)

# Add year and month columns for partitioning (extracted from datee)
df_bronze = df_bronze.withColumn("event_ts", to_timestamp(col("datee"))) \
                     .withColumn("year", year_fn(col("event_ts"))) \
                     .withColumn("month", month_fn(col("event_ts")))

logger.info("✔️ Transformations appliquées (colonnes métier extraites)")
logger.info(f"📊 Lignes valides (JSON parsé): {df_bronze.count():,}")

# Afficher le schéma final
df_bronze.printSchema()

# Afficher un échantillon transformé
df_bronze.show(5, truncate=False)

# ───────────────────────────────────────────────────────────────
# 4) ÉCRITURE EN DELTA LAKE DANS BRONZE
# ───────────────────────────────────────────────────────────────
bronze_path = "s3a://bronze/earthquakes"

logger.info(f"📤 Écriture des données en Delta Lake: {bronze_path}")

try:
    # Écrire en Delta Lake en mode append pour n'ajouter que les nouvelles données
    df_bronze.write \
        .format("delta") \
        .mode("append") \
        .partitionBy('year', 'month') \
        .save(bronze_path)
    
    logger.info("✔️ Écriture en Delta Lake réussie!")
    
except Exception as e:
    logger.error(f"❌ Erreur lors de l'écriture en Delta Lake: {e}")
    raise e

# ───────────────────────────────────────────────────────────────
# 5) VÉRIFICATION DES DONNÉES BRONZE
# ───────────────────────────────────────────────────────────────
logger.info("📥 Vérification des données dans Bronze...")

try:
    df_verify = spark.read.format("delta").load(bronze_path)
    total_rows = df_verify.count()
    
    logger.info(f"✔️ Total de lignes dans Bronze (Delta Lake): {total_rows:,}")
    logger.info(f"📋 Colonnes: {df_verify.columns}")
    
    # Afficher quelques statistiques
    df_verify.show(5, truncate=False)
    
except Exception as e:
    logger.error(f"❌ Erreur lors de la vérification: {e}")
    raise e

# ───────────────────────────────────────────────────────────────
# 6) NETTOYAGE
# ───────────────────────────────────────────────────────────────
logger.info("🎉 TRANSFORMATION RAW → BRONZE TERMINÉE AVEC SUCCÈS!")
logger.info(f"📍 Données Delta Lake disponibles dans: {bronze_path}")

spark.stop()
logger.info("✔️ SparkSession arrêtée")
