# Builds unchanged Telegraf v1.41.0 with only the plugins of telegraf.conf, as its custom_builder does:
# https://github.com/influxdata/telegraf/blob/v1.41.0/tools/custom_builder/README.md
FROM golang:1.27.0-alpine AS build
RUN apk add --no-cache git
WORKDIR /src
RUN git init -q . \
 && git fetch -q --depth 1 https://github.com/influxdata/telegraf.git 15a441866befdc909843cd310cc8612504daf3c2 \
 && git checkout -q FETCH_HEAD
RUN CGO_ENABLED=0 go build -p 4 \
    -tags "custom,inputs.kafka_consumer,outputs.http,parsers.influx,serializers.influx" \
    -ldflags "-X github.com/influxdata/telegraf/internal.Version=1.41.0" -o /telegraf ./cmd/telegraf

FROM scratch
COPY --from=build /telegraf /telegraf
COPY telegraf.conf /telegraf.conf
USER 1000
ENTRYPOINT ["/telegraf", "--config", "/telegraf.conf"]
