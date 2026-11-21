#!/usr/bin/env bash
# Builds every Pipeforge Go image sequentially to keep memory use low.
# Object storage uses the prebuilt S3-compatible SeaweedFS image (see
# deploy/docker-compose.seaweed.yml); the MinIO source build is available in
# deploy/minio.Dockerfile for environments with more headroom.
set -euo pipefail
cd "$(dirname "$0")/.."

build_service() {
  echo ">>> building $1"
  docker build -q -f deploy/Dockerfile.service --build-arg SERVICE="$1" -t "pipeforge-$1" .
}

build_worker() {
  local svc="$1" pkgs="$2"
  echo ">>> building $svc"
  docker build -q -f deploy/Dockerfile.worker \
    --build-arg SERVICE="$svc" --build-arg PACKAGES="$pkgs" -t "pipeforge-$svc" .
}

build_service kafka-doctor
docker tag pipeforge-kafka-doctor pipeforge-kafka-init
build_service auth-svc
build_service gateway
build_service ingest-svc
build_service router-svc
build_service status-svc
build_service webhook-svc
build_service billing-svc
build_worker worker-thumbnail "ffmpeg"
build_worker worker-ocr "tesseract-ocr tesseract-ocr-data-eng poppler-utils"
build_worker worker-transcode "ffmpeg"
build_service itest
echo "ALL IMAGES BUILT"
