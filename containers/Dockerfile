# Apache Spark Docker image with S3 support
# https://hub.docker.com/r/apache/spark
FROM apache/spark:4.1.1

USER root

# Install Hadoop-AWS and AWS SDK V2 Bundle JARs for S3 support
# Hadoop 3.4+ uses AWS SDK V2 (software.amazon.awssdk)
RUN curl -o /opt/spark/jars/hadoop-aws-3.4.2.jar \
    https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/3.4.2/hadoop-aws-3.4.2.jar && \
    curl -o /opt/spark/jars/bundle-2.41.15.jar \
    https://repo1.maven.org/maven2/software/amazon/awssdk/bundle/2.41.15/bundle-2.41.15.jar

# Copy Spark configuration with S3 defaults
#COPY spark-defaults.conf /opt/spark/conf/spark-defaults.conf

# Install additional Python packages for data processing
RUN pip install --no-cache-dir pandas pyarrow boto3

USER spark