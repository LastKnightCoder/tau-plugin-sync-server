FROM golang:1.26-alpine AS build
WORKDIR /build
COPY server/go.mod server/go.sum ./
RUN go mod download
COPY server/ ./
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /tau-sync-server ./cmd/tau-sync-server

FROM alpine:3.22
RUN apk add --no-cache ca-certificates && addgroup -g 10001 tau && adduser -D -H -u 10001 -G tau tau && mkdir /data && chown tau:tau /data && chmod 700 /data
COPY --from=build /tau-sync-server /tau-sync-server
USER 10001:10001
ENV TAU_SYNC_ADDR=:8080 TAU_SYNC_DATA_DIR=/data
EXPOSE 8080
STOPSIGNAL SIGTERM
ENTRYPOINT ["/tau-sync-server"]
