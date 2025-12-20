import argparse
import logging
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, to_timestamp, current_timestamp, year, month, dayofmonth,
    when, row_number, lit, udf
)
from pyspark.sql.types import StringType
from pyspark.sql import Window
from delta.tables import DeltaTable


logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("Silver-to-Gold")


def build_spark(app_name='Silver-to-Gold'):
    return (
        SparkSession.builder
        .appName(app_name)
        .config('spark.hadoop.fs.s3a.endpoint', 'http://minio.minio.svc.cluster.local:9000')
        .config('spark.hadoop.fs.s3a.access.key', 'minioadmin')
        .config('spark.hadoop.fs.s3a.secret.key', 'minioadmin')
        .config('spark.hadoop.fs.s3a.path.style.access', 'true')
        .config('spark.hadoop.fs.s3a.impl', 'org.apache.hadoop.fs.s3a.S3AFileSystem')
        .getOrCreate()
    )


def enrich(df):
    # Ensure event_ts exists and types are correct
    if 'event_ts' in df.columns:
        df = df.withColumn('event_ts', to_timestamp(col('event_ts')))
    else:
        df = df.withColumn('event_ts', to_timestamp(col('kafka_timestamp')))

    df = df.withColumn('magnitude', col('magnitude').cast('double'))
    df = df.withColumn('depth', col('depth').cast('double'))
    df = df.withColumn('ingest_ts', current_timestamp())

    # magnitude bins and alert level
    df = df.withColumn('magnitude_bin',
                       when(col('magnitude') >= 7, '7+')
                       .when(col('magnitude') >= 5, '5-7')
                       .when(col('magnitude') >= 3, '3-5')
                       .otherwise('<3'))

    df = df.withColumn('alert_level',
                       when(col('magnitude') >= 6, 'high')
                       .when(col('magnitude') >= 4, 'medium')
                       .otherwise('low'))

    # Ensure year/month columns exist for partitioning (in case Silver doesn't have them)
    if 'year' not in df.columns:
        df = df.withColumn('year', year(col('event_ts')))
    if 'month' not in df.columns:
        df = df.withColumn('month', month(col('event_ts')))

    # Add country_code (ISO 3166-1 alpha-2). Try pycountry if available, otherwise fall back to small mapping.
    try:
        import pycountry
        def name_to_alpha2(n):
            try:
                if n is None:
                    return None
                return pycountry.countries.lookup(n).alpha_2
            except Exception:
                return None
    except Exception:
        country_map = {
            'United States': 'US', 'United Kingdom': 'GB', 'Russia': 'RU', 'China': 'CN',
            'Japan': 'JP', 'France': 'FR', 'Spain': 'ES', 'Mexico': 'MX', 'Canada': 'CA',
            'Italy': 'IT', 'Germany': 'DE', 'Chile': 'CL', 'Indonesia': 'ID', 'New Zealand': 'NZ',
            'Australia': 'AU', 'Philippines': 'PH', 'Greece': 'GR', 'Turkey': 'TR', 'Peru': 'PE',
            'Ecuador': 'EC', 'Colombia': 'CO', 'India': 'IN', 'Pakistan': 'PK', 'Iran': 'IR',
            'Nepal': 'NP', 'Argentina': 'AR', 'Brazil': 'BR'
        }
        def name_to_alpha2(n):
            if n is None:
                return None
            return country_map.get(n)

    to_alpha2 = udf(name_to_alpha2, StringType())
    if 'country' in df.columns:
        df = df.withColumn('country_code', to_alpha2(col('country')))
    else:
        df = df.withColumn('country_code', lit(None).cast(StringType()))

    return df


def dedupe_keep_latest(df):
    if 'id' not in df.columns:
        return df
    w = Window.partitionBy('id').orderBy(col('event_ts').desc())
    return df.withColumn('_rn', row_number().over(w)).filter(col('_rn') == 1).drop('_rn')


def upsert_delta(spark, df, target_path, key='id'):
    if DeltaTable.isDeltaTable(spark, target_path):
        delta = DeltaTable.forPath(spark, target_path)
        (delta.alias('t')
             .merge(df.alias('s'), f't.{key} = s.{key}')
             .whenMatchedUpdateAll()
             .whenNotMatchedInsertAll()
             .execute())
        logger.info('Merged into existing Delta at %s', target_path)
    else:
        # Partition by year/month for query performance
        df.write.format('delta').mode('overwrite').partitionBy('year', 'month').save(target_path)
        logger.info('Wrote new Delta table to %s (partitioned by year/month)', target_path)


def main(silver_path, gold_fact, since):
    spark = build_spark()

    logger.info('Reading silver table from %s', silver_path)
    df = spark.read.format('delta').load(silver_path)

    # If since not provided, try to detect last processed event_ts from gold table
    if not since:
        try:
            if DeltaTable.isDeltaTable(spark, gold_fact):
                g = spark.read.format('delta').load(gold_fact)
                max_row = g.selectExpr('max(event_ts) as max_ts').collect()
                max_ts = max_row[0]['max_ts'] if max_row and max_row[0] is not None else None
                if max_ts is not None:
                    since = max_ts
                    logger.info('Auto-detected last processed event_ts in gold: %s', since)
        except Exception:
            logger.warning('Could not detect last event_ts from gold; processing all rows')

    if since:
        logger.info('Filtering incremental rows since %s', since)
        df = df.filter(col('event_ts') > since)

    before = df.count()
    logger.info('Rows read from silver: %d', before)

    # Enrich with additional columns
    df = enrich(df)
    df = dedupe_keep_latest(df)
    after_clean = df.count()
    removed = before - after_clean
    logger.info('After enrich/dedupe: %d rows (removed %d)', after_clean, removed)

    # Upsert to earthquakes_fact table (contains all original columns + enrichment columns)
    upsert_delta(spark, df, gold_fact, key='id' if 'id' in df.columns else None)
    logger.info('earthquakes_fact table updated with all columns + enrichment (magnitude_bin, alert_level, ingest_ts)')

    spark.stop()
    logger.info('Silver -> Gold job finished')


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--silver-path', default='s3a://silver/earthquakes')
    parser.add_argument('--gold-fact', default='s3a://gold/earthquakes_fact')
    parser.add_argument('--since', default=None, help='Optional ISO timestamp to run incrementally (event_ts > since)')
    args = parser.parse_args()

    main(args.silver_path, args.gold_fact, args.since)
