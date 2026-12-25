# Builds two unchanged services of go-zero-looklook v1.0.7, and a database with the project's own table definition.
FROM golang:1.22.12-alpine AS build
RUN apk add --no-cache git
WORKDIR /src
RUN git init -q . \
 && git fetch -q --depth 1 https://github.com/Mikaelemmmm/go-zero-looklook.git fdd7dadc4f6a0ce1bed13c92255577bdd4345605 \
 && git checkout -q FETCH_HEAD
RUN CGO_ENABLED=0 go build -o /out/order-mq ./app/order/cmd/mq \
 && CGO_ENABLED=0 go build -o /out/order-rpc ./app/order/cmd/rpc

FROM mysql:8.0.40 AS database
COPY --from=build --chmod=644 /src/deploy/sql/looklook_order.sql /docker-entrypoint-initdb.d/

FROM alpine:3.21 AS app
RUN apk add --no-cache tzdata
COPY --from=build /out/ /app/
COPY order-rpc.yaml /config/
USER 1000
