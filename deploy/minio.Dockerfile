# MinIO is no longer published on Docker Hub, so build it from source in Docker.
FROM golang:1.23-bookworm AS build
ENV GOPROXY=https://proxy.golang.org,direct \
    CGO_ENABLED=0 \
    GOBIN=/out
RUN go install github.com/minio/minio@v0.0.0-20241002175041-ded0b19d97bb

FROM alpine:3.20
RUN apk add --no-cache ca-certificates
COPY --from=build /out/minio /usr/local/bin/minio
RUN mkdir -p /data && adduser -D -u 10001 minio && chown -R minio:minio /data
USER minio
EXPOSE 9000 9001
ENTRYPOINT ["minio"]
CMD ["server", "/data", "--console-address", ":9001"]
