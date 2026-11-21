COMPOSE := COMPOSE_PARALLEL_LIMIT=1 docker compose -f deploy/docker-compose.yml --env-file .env
ALL_PROFILES := --profile core --profile full --profile billing --profile test
GO := docker run --rm -v $(CURDIR):/src -v pipeforge-gomod:/go/pkg/mod -w /src -e GOPROXY=https://proxy.golang.org,direct golang:1.23-bookworm

.PHONY: dev up-core up-full up-billing down logs doctor kafka-topics test test-integration proto clean

dev: up-core
	@echo "Pipeforge core is up. Gateway: http://localhost:18080"
	@$(COMPOSE) $(ALL_PROFILES) logs -f gateway router-svc worker-thumbnail worker-ocr

up-core:
	$(COMPOSE) --profile core up -d

up-full:
	$(COMPOSE) --profile full up -d

up-billing:
	$(COMPOSE) --profile billing up -d

build:
	bash scripts/build-images.sh

down:
	$(COMPOSE) $(ALL_PROFILES) down

logs:
	$(COMPOSE) $(ALL_PROFILES) logs -f

doctor:
	$(COMPOSE) up -d --wait kafka
	$(COMPOSE) run --rm kafka-init

kafka-topics:
	$(COMPOSE) exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list

test:
	$(GO) bash -c 'go build -buildvcs=false ./... && go test -buildvcs=false ./...'

test-integration:
	bash scripts/test-integration.sh

proto:
	docker build -f deploy/protoc.Dockerfile -t pipeforge/protoc:local deploy
	docker run --rm -v $(CURDIR):/work pipeforge/protoc:local protoc \
	  --go_out=. --go_opt=module=github.com/pipeforge/pipeforge \
	  --go-grpc_out=. --go-grpc_opt=module=github.com/pipeforge/pipeforge \
	  proto/auth.proto

clean:
	$(COMPOSE) $(ALL_PROFILES) down -v --remove-orphans
