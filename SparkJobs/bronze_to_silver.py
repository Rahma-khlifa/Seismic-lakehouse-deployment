from pyspark.sql import SparkSession
from delta.tables import DeltaTable
from pyspark.sql.functions import (
    col, to_timestamp, year, month, hour, minute, when, lit
)
import logging


logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("Bronze-to-Silver")


def season_from_month_expr(m_col):
    return when((m_col == 12) | (m_col <= 2), lit('winter')) \
        .when((m_col >= 3) & (m_col <= 5), lit('spring')) \
        .when((m_col >= 6) & (m_col <= 8), lit('summer')) \
        .otherwise(lit('autumn'))


def main(bronze_path='s3a://bronze/earthquakes', silver_path='s3a://silver/earthquakes'):
    spark = (
        SparkSession.builder
        .appName('Bronze-to-Silver')
        .config('spark.hadoop.fs.s3a.endpoint', 'http://minio.minio.svc.cluster.local:9000')
        .config('spark.hadoop.fs.s3a.access.key', 'minioadmin')
        .config('spark.hadoop.fs.s3a.secret.key', 'minioadmin')
        .config('spark.hadoop.fs.s3a.path.style.access', 'true')
        .config('spark.hadoop.fs.s3a.impl', 'org.apache.hadoop.fs.s3a.S3AFileSystem')
        .getOrCreate()
    )

    logger.info(f'Reading bronze from: {bronze_path}')
    df = spark.read.format('delta').load(bronze_path)

    logger.info('Initial schema: %s', df.schema.simpleString())

    # 1) Drop exact duplicate rows
    df = df.dropDuplicates()
    logger.info('After dropDuplicates: %d rows', df.count())

    # 2) Null checks - report null counts per column
    null_counts = {c: df.filter(col(c).isNull() | (col(c) == '')).count() for c in df.columns}
    logger.info('Null/empty counts per column: %s', null_counts)

    # If the `place` column exists in bronze, drop it (we don't want it in Silver)
    if 'place' in df.columns:
        df = df.drop('place')
        logger.info("Dropped column 'place' from dataframe")

    # 3) Drop rows missing essential fields if present
    essential = []
    for col_name in ('latitude', 'longitude', 'magnitude', 'datee'):
        if col_name in df.columns:
            essential.append(col_name)
    if essential:
        before = df.count()
        df = df.dropna(subset=essential)
        logger.info('Dropped %d rows missing essential columns %s', before - df.count(), essential)

    # 4) Parse timestamp column 'datee' if present
    if 'datee' in df.columns:
        df = df.withColumn('event_ts', to_timestamp(col('datee')))
    else:
        # try kafka timestamp if available
        if 'kafka_timestamp' in df.columns:
            df = df.withColumn('event_ts', to_timestamp(col('kafka_timestamp')))

    # Incremental ingestion: if Silver exists, only process new rows (event_ts > max in Silver)
    try:
        if DeltaTable.isDeltaTable(spark, silver_path):
            silver = spark.read.format('delta').load(silver_path)
            max_row = silver.selectExpr('max(event_ts) as max_ts').collect()
            max_ts = max_row[0]['max_ts'] if max_row and max_row[0] is not None else None
            if max_ts is not None and 'event_ts' in df.columns:
                logger.info(f'Incremental mode: only ingest rows with event_ts > {max_ts}')
                df = df.filter(col('event_ts') > max_ts)
    except Exception:
        logger.warning('Could not determine existing Silver state; ingesting all available data')

    # 5) Add time-based columns
    if 'event_ts' in df.columns:
        df = df.withColumn('year', year(col('event_ts'))) \
               .withColumn('month', month(col('event_ts'))) \
               .withColumn('hour', hour(col('event_ts'))) \
               .withColumn('minute', minute(col('event_ts'))) \
               .withColumn('season', season_from_month_expr(col('month')))

    # 6) Simple outlier removal: drop rows where magnitude < 0 or depth < 0
    before = df.count()
    if 'magnitude' in df.columns:
        df = df.filter(col('magnitude') >= 0)
    if 'depth' in df.columns:
        df = df.filter(col('depth') >= 0)
    removed = before - df.count()
    logger.info('Removed %d rows with negative magnitude or depth', removed)

    # 8) Final dedupe by event id if present
    if 'id' in df.columns:
        before = df.count()
        df = df.dropDuplicates(['id'])
        logger.info('Dropped duplicates by id: removed %d rows', before - df.count())

    # 9) Write cleaned silver Delta table partitioned by year/month for performance
    logger.info('Writing silver to: %s', silver_path)
    if DeltaTable.isDeltaTable(spark, silver_path):
        # Merge by id if available, else append
        if 'id' in df.columns:
            delta = DeltaTable.forPath(spark, silver_path)
            (delta.alias('t')
                 .merge(df.alias('s'), 't.id = s.id')
                 .whenMatchedUpdateAll()
                 .whenNotMatchedInsertAll()
                 .execute())
            logger.info('Merged incremental rows into existing Silver Delta')
        else:
            df.write.format('delta').mode('append').partitionBy('year', 'month').save(silver_path)
            logger.info('Appended incremental rows into existing Silver Delta')
    else:
        (df.write.format('delta')
           .mode('overwrite')
           .option('overwriteSchema', 'true')
           .partitionBy('year', 'month')
           .save(silver_path))

    logger.info('✔️ Bronze → Silver pipeline completed')
    spark.stop()


if __name__ == '__main__':
    main()
