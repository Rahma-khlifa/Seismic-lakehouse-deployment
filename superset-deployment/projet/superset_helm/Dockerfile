FROM apache/superset:latest

###########################################
# Install system dependencies
###########################################
USER root

RUN apt-get update && apt-get install -y --no-install-recommends \
        build-essential \
        libjpeg-dev \
        zlib1g-dev \
        libsasl2-dev \
        python3-dev \
    && rm -rf /var/lib/apt/lists/*

###########################################
# Python dependencies for Superset + Spark Thrift Server
###########################################
RUN pip install --no-cache-dir \
        Pillow \
        redis \
        psycopg2-binary \
        celery \
        pyhive[hive] \
        thrift \
        thrift-sasl \
        sasl

###########################################
# Add Hive/Spark JDBC Drivers (for Thrift Server)
###########################################
RUN mkdir -p /opt/superset/jdbc-drivers

# Hive JDBC driver
RUN curl -L -o /opt/superset/jdbc-drivers/hive-jdbc.jar \
    https://repo1.maven.org/maven2/org/apache/hive/hive-jdbc/3.1.3/hive-jdbc-3.1.3-standalone.jar

# Spark JDBC driver
RUN curl -L -o /opt/superset/jdbc-drivers/spark-jdbc-driver.jar \
    https://repo1.maven.org/maven2/org/apache/spark/spark-sql_2.12/3.5.1/spark-sql_2.12-3.5.1.jar

###########################################
# S3 / MinIO support for spark connectors
# (not used directly by Superset but kept for completeness)
###########################################
RUN curl -L -o /opt/superset/jdbc-drivers/hadoop-aws.jar \
    https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar

RUN curl -L -o /opt/superset/jdbc-drivers/aws-java-sdk-bundle.jar \
    https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/1.12.760/aws-java-sdk-bundle-1.12.760.jar

###########################################
# Restore superset user
###########################################
USER superset

# Entrypoint inherited
