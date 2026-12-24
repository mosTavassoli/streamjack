# Builds the unchanged Kafka driver of OLake Go v1.3.2 and its Iceberg writer, like its own Dockerfile and Makefile:
# https://github.com/datazip-inc/olake-go/blob/v1.3.2/Dockerfile
FROM alpine/git:2.49.1 AS source
WORKDIR /src
RUN git init -q . \
 && git fetch -q --depth 1 https://github.com/datazip-inc/olake-go.git 7882aa1633bb74c8d4a21062da4e9e503099d86b \
 && git checkout -q FETCH_HEAD

FROM maven:3.9-eclipse-temurin-17 AS writer
COPY --from=source /src/destination/iceberg/olake-iceberg-java-writer /build
WORKDIR /build
RUN mvn --batch-mode --quiet clean package -Dmaven.test.skip=true

FROM golang:1.26.12-bookworm AS driver
COPY --from=source /src /src
WORKDIR /src/drivers/kafka
RUN CGO_ENABLED=0 go build -p 3 -o /olake main.go

FROM eclipse-temurin:17-jre-noble AS app
RUN apt-get update && apt-get install -y --no-install-recommends iproute2 lsof && rm -rf /var/lib/apt/lists/*
WORKDIR /home
COPY --from=driver /olake /home/olake
COPY --from=writer /build/target/olake-iceberg-java-writer-0.0.1-SNAPSHOT.jar /home/olake-iceberg-java-writer.jar
COPY --from=source /src/drivers/kafka/resources/spec.json /drivers/kafka/resources/spec.json
COPY --from=source /src/destination/iceberg/resources/spec.json /destination/iceberg/resources/spec.json
COPY --from=source /src/destination/parquet/resources/spec.json /destination/parquet/resources/spec.json
ENV DRIVER_VERSION=v1.3.2
RUN mkdir /config && chown -R 1000:1000 /home /config
USER 1000
ENTRYPOINT ["./olake"]
