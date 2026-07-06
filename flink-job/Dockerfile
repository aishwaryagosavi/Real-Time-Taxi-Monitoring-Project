FROM flink:1.20.1-scala_2.12-java21

RUN apt-get update && \
    apt-get install -y python3 python3-pip wget && \
    ln -s /usr/bin/python3 /usr/bin/python

RUN pip3 install apache-flink==1.18.1 redis

# Download the Kafka connector JAR into Flink's lib folder
RUN wget -P /opt/flink/lib \
    https://repo1.maven.org/maven2/org/apache/flink/flink-connector-kafka/3.0.2-1.18/flink-connector-kafka-3.0.2-1.18.jar

# Also needed — Kafka clients JAR
RUN wget -P /opt/flink/lib \
    https://repo1.maven.org/maven2/org/apache/kafka/kafka-clients/3.4.0/kafka-clients-3.4.0.jar

WORKDIR /opt/flink-job
COPY . .