# Kafka Connect + conector Oracle do Debezium, montado a partir da imagem oficial do Apache Kafka.
# O plugin vem do Maven Central e é conferido pelo SHA-1 publicado lá. Ele já inclui o ojdbc11,
# o LogMiner e o SMT Outbox Event Router (debezium-core).
ARG KAFKA_IMAGE=apache/kafka:4.3.1
FROM ${KAFKA_IMAGE}

ARG DEBEZIUM_VERSION=3.8.0.Final
ARG MAVEN=https://repo1.maven.org/maven2/io/debezium/debezium-connector-oracle

USER root
RUN set -eu; \
    url="$MAVEN/$DEBEZIUM_VERSION/debezium-connector-oracle-$DEBEZIUM_VERSION-plugin.tar.gz"; \
    mkdir -p /opt/connect-plugins; cd /tmp; \
    wget -q -O plugin.tgz "$url"; \
    wget -q -O plugin.tgz.sha1 "$url.sha1"; \
    echo "$(cut -c1-40 plugin.tgz.sha1)  plugin.tgz" | sha1sum -c -; \
    tar xzf plugin.tgz -C /opt/connect-plugins; \
    rm -f plugin.tgz plugin.tgz.sha1
COPY connect-distributed.properties /opt/kafka/config/pix-connect.properties
USER appuser

EXPOSE 8083
CMD ["/opt/kafka/bin/connect-distributed.sh", "/opt/kafka/config/pix-connect.properties"]
