FROM flink:1.17.1-java11

# Instalar Python 3.10
RUN apt-get update -y && \
    apt-get install -y python3 python3-pip python3-dev && ln -s /usr/bin/python3 /usr/bin/python

# Instalar librerías de PyFlink
COPY requirements.txt /opt/flink/
RUN pip3 install -r /opt/flink/requirements.txt

# Descargar Conector de Kafka para Flink (Vital)
RUN mkdir -p /opt/flink/lib
RUN wget -P /opt/flink/lib/ https://repo.maven.apache.org/maven2/org/apache/flink/flink-sql-connector-kafka/1.17.1/flink-sql-connector-kafka-1.17.1.jar

COPY job.py /opt/flink/