# Build stage
FROM golang:1.24-alpine AS builder
WORKDIR /src

COPY go.mod ./
RUN go mod download

COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/mini-redis ./cmd/server

# Runtime stage
FROM alpine:3.21
WORKDIR /app

RUN adduser -D -u 10001 appuser
COPY --from=builder /out/mini-redis /app/mini-redis
RUN chown -R appuser:appuser /app

USER appuser
EXPOSE 8080

# Bind Primary & Read-Replica TCP internally on loopback, seed demo keys if empty, and use cloud $PORT for HTTP.
ENTRYPOINT ["/app/mini-redis", "-addr", "127.0.0.1:6379", "-replica-addr", "127.0.0.1:6380", "-max-keys", "500", "-aof", "/tmp/appendonly.aof", "-seed-demo"]
