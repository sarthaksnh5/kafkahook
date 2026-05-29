FROM golang:1.25-alpine AS builder

WORKDIR /app

RUN apk add --no-cache git ca-certificates

COPY go.mod go.sum ./
RUN go mod download

COPY . .

RUN CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build \
    -ldflags="-s -w" \
    -o kafkahook ./cmd/main.go

FROM alpine:3.19

ARG VERSION=dev

LABEL org.opencontainers.image.title="KafkaHook Engine" \
      org.opencontainers.image.description="Kafka consumer and HTTP webhook delivery engine" \
      org.opencontainers.image.source="https://github.com/kafkahook/kafkahook" \
      org.opencontainers.image.version="${VERSION}"

RUN apk --no-cache add ca-certificates tzdata wget \
    && addgroup -S appgroup \
    && adduser -S appuser -G appgroup -u 10001

WORKDIR /app

COPY --from=builder /app/kafkahook .
COPY --from=builder /app/migrations ./migrations

RUN chown -R appuser:appgroup /app

USER appuser

# Runtime config: pass env at container start (see infra/engine.env.example).
# Required: KAFKA_BROKERS, KAFKA_GROUP_ID, POSTGRES_DSN, REDIS_ADDR

EXPOSE 8080

HEALTHCHECK --interval=30s --timeout=5s --start-period=15s --retries=3 \
    CMD wget -q --spider http://127.0.0.1:8080/health || exit 1

CMD ["./kafkahook"]
