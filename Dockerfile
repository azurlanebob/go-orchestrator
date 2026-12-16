# syntax=docker/dockerfile:1

FROM golang:1.24-alpine AS dev

RUN apk add --no-cache git ca-certificates tzdata \
    && go install github.com/air-verse/air@latest

WORKDIR /app
COPY go.mod go.sum* ./
RUN go mod download

EXPOSE 8081
CMD ["air", "-c", ".air.toml"]

FROM golang:1.24-alpine AS builder

RUN apk add --no-cache ca-certificates tzdata
WORKDIR /app
COPY go.mod go.sum* ./
RUN go mod download
COPY . .

RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/go-orchestrator ./cmd/server

FROM alpine:3.21 AS production

RUN apk add --no-cache ca-certificates tzdata \
    && addgroup -g 1000 -S app && adduser -u 1000 -S app -G app

WORKDIR /app
COPY --from=builder --chown=app:app /out/go-orchestrator /app/go-orchestrator

USER app
EXPOSE 8081

HEALTHCHECK --interval=15s --timeout=3s --start-period=5s --retries=3 \
    CMD wget -qO- http://127.0.0.1:8081/healthz || exit 1

ENTRYPOINT ["/app/go-orchestrator"]
