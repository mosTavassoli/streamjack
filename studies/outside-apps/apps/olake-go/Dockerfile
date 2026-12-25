# Builds the unchanged Kafka driver of OLake Go v1.3.2 and its Iceberg writer, like its own Dockerfile and Makefile:
# https://github.com/datazip-inc/olake-go/blob/v1.3.2/Dockerfile
FROM alpine/git:2.49.1@sha256:c0280cf9572316299b08544065d3bf35db65043d5e3963982ec50647d2746e26 AS source
WORKDIR /src
RUN git init -q . \
 && git fetch -q --depth 1 https://github.com/datazip-inc/olake-go.git 7882aa1633bb74c8d4a21062da4e9e503099d86b \
 && git checkout -q FETCH_HEAD

FROM maven:3.9-eclipse-temurin-17@sha256:1a352420f7aba21f5ad08df31bab55f74c013fb491f1ae8ab1dd7ff9ed698584 AS writer
COPY --from=source /src/destination/iceberg/olake-iceberg-java-writer /build
WORKDIR /build
RUN mvn --batch-mode --quiet clean package -Dmaven.test.skip=true

FROM golang:1.26.12-bookworm@sha256:d82c8c8dab5c865232fec0667bc1d1e7796800739ec1cac0c9ba88dd744adeb0 AS driver
COPY --from=source /src /src
WORKDIR /src/drivers/kafka
RUN CGO_ENABLED=0 go build -p 3 -o /olake main.go

FROM python:3.12.12-slim-bookworm@sha256:593bd06efe90efa80dc4eee3948be7c0fde4134606dd40d8dd8dbcade98e669c AS reader
COPY reader-requirements.txt /opt/reader-requirements.txt
RUN pip install --no-cache-dir --only-binary=:all: -r /opt/reader-requirements.txt
COPY read.py /opt/read.py
USER 1000
ENTRYPOINT ["python", "/opt/read.py"]

FROM eclipse-temurin:17-jre-noble@sha256:f6a19c1962bad247c71c7a265ea3bd4798a09791fd09b5b43ef91cca6c70902e AS app
RUN apt-get update && apt-get install -y --no-install-recommends iproute2 lsof && rm -rf /var/lib/apt/lists/*
WORKDIR /home
COPY --from=driver /olake /home/olake
COPY --from=writer /build/target/olake-iceberg-java-writer-0.0.1-SNAPSHOT.jar /home/olake-iceberg-java-writer.jar
COPY --from=source /src/drivers/kafka/resources/spec.json /drivers/kafka/resources/spec.json
COPY --from=source /src/destination/iceberg/resources/spec.json /destination/iceberg/resources/spec.json
COPY --from=source /src/destination/parquet/resources/spec.json /destination/parquet/resources/spec.json
COPY sync.sh /home/sync.sh
ENV DRIVER_VERSION=v1.3.2
RUN mkdir /config && chown -R 1000:1000 /home /config
USER 1000
ENTRYPOINT ["./olake"]
