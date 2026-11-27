FROM golang:1.27.1-alpine AS builder
WORKDIR /app
COPY . .
RUN go build -o memcached  ./cmd/memcached
RUN go build -o mcrouter   ./cmd/mcrouter
RUN go build -o mcsqueal   ./cmd/mcsqueal
RUN go build -o loadgen    ./cmd/loadgen

FROM alpine:3.19
WORKDIR /app
COPY --from=builder /app/memcached .
COPY --from=builder /app/mcrouter .
COPY --from=builder /app/mcsqueal .
COPY --from=builder /app/loadgen .
COPY topology.json .
CMD ["./memcached"]
