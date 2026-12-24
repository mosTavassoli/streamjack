# Builds the unchanged community edition (Apache-2.0) of Redpanda Connect v4.124.0:
# https://github.com/redpanda-data/connect/blob/v4.124.0/taskfiles/build.yml
FROM golang:1.27.4-alpine AS build
RUN apk add --no-cache git
WORKDIR /src
RUN git init -q . \
 && git fetch -q --depth 1 https://github.com/redpanda-data/connect.git 1cefe1395c7118bba04315746a23f82253bd0169 \
 && git checkout -q FETCH_HEAD
# It contains hundreds of connectors. One package at a time and early garbage collection keep the memory low.
RUN CGO_ENABLED=0 GOGC=50 go build -p 2 -ldflags "-w -s -X main.Version=v4.124.0" \
    -o /redpanda-connect ./cmd/redpanda-connect-community

FROM scratch
COPY --from=build /redpanda-connect /redpanda-connect
COPY connect.yaml /connect.yaml
USER 1000
ENTRYPOINT ["/redpanda-connect", "run", "/connect.yaml"]
