FROM golang:1.23-bookworm
RUN apt-get update -qq && apt-get install -y -qq protobuf-compiler
ENV GOPROXY=https://proxy.golang.org,direct
RUN go install google.golang.org/protobuf/cmd/protoc-gen-go@v1.34.2 && \
    go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@v1.4.0
WORKDIR /work
