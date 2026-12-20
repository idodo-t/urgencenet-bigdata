# Image commune : Spark 3.5.1 + Python 3 + JupyterLab.
# Master, Workers et driver (Jupyter) utilisent la MEME image => memes versions
# de Python et de Spark partout (evite les erreurs "Python in worker has different version").
FROM apache/spark:3.5.1-scala2.12-java17-python3-ubuntu

USER root
RUN pip3 install --no-cache-dir jupyterlab==4.2.5 requests==2.32.3 kafka-python==2.0.2 \
    matplotlib==3.9.2 networkx==3.3 pandas==2.2.2 pyarrow==17.0.0 \
    delta-spark==3.2.1 graphframes==0.6

# Jars S3A (MinIO) pre-telecharges : evite tout telechargement au demarrage des jobs
ADD https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar /opt/spark/jars/
ADD https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar /opt/spark/jars/
RUN chmod 644 /opt/spark/jars/hadoop-aws-3.3.4.jar /opt/spark/jars/aws-java-sdk-bundle-1.12.262.jar



WORKDIR /workspace
