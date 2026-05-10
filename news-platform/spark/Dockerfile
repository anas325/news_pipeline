FROM bitnamilegacy/spark:3.5

USER root

# Bitnami spark runs as UID 1001 with no entry in /etc/passwd, which makes
# Hadoop's UnixLoginModule throw "invalid null input: name". Give it one.
RUN echo "spark:x:1001:0:Spark:/tmp:/bin/bash" >> /etc/passwd

COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt

# Hadoop AWS jars for s3a:// access to MinIO
ENV HADOOP_AWS_VERSION=3.3.4
ENV AWS_SDK_VERSION=1.12.262
RUN mkdir -p /opt/bitnami/spark/jars && \
    cd /opt/bitnami/spark/jars && \
    curl -fsSL -O https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/${HADOOP_AWS_VERSION}/hadoop-aws-${HADOOP_AWS_VERSION}.jar && \
    curl -fsSL -O https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/${AWS_SDK_VERSION}/aws-java-sdk-bundle-${AWS_SDK_VERSION}.jar && \
    curl -fsSL -O https://jdbc.postgresql.org/download/postgresql-42.7.3.jar

USER 1001
