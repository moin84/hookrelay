FROM golang:1.27-alpine AS builder
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -o /out/ingest-svc ./services/ingest-svc/cmd/api && \
    CGO_ENABLED=0 go build -trimpath -o /out/ops-svc ./services/ops-svc/cmd/api && \
    CGO_ENABLED=0 go build -trimpath -o /out/webhook-dispatcher-svc ./services/webhook-dispatcher-svc/cmd/worker && \
    CGO_ENABLED=0 go build -trimpath -o /out/email-dispatcher-svc ./services/email-dispatcher-svc/cmd/worker && \
    CGO_ENABLED=0 go build -trimpath -o /out/chaos-receiver ./tools/chaos-receiver/cmd

FROM golang:1.27-alpine AS migration-builder
RUN CGO_ENABLED=0 GOBIN=/out go install -tags='no_clickhouse no_libsql no_mssql no_mysql no_sqlite3 no_vertica no_ydb' github.com/pressly/goose/v3/cmd/goose@v3.24.1

FROM alpine:3.23 AS migrate
WORKDIR /app
COPY --from=migration-builder /out/goose /usr/local/bin/goose
COPY migrations ./migrations
USER 65532:65532
ENTRYPOINT ["goose", "-dir", "/app/migrations"]
CMD ["up"]

FROM alpine:3.23 AS runtime
RUN apk add --no-cache ca-certificates
COPY --from=builder /out/ /usr/local/bin/
USER 65532:65532
