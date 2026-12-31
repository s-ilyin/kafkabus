-include .env
export

BUILD_DIR := ./build
DOCKER_COMPOSE := docker compose -f $(BUILD_DIR)/docker-compose.test.yml
INTEGRATION_TAG := kafkabus_integration
KAFKA_BROKERS ?= 127.0.0.1:9094
GOLANGCI_LINT ?= golangci-lint
CONTRIB_MODULES := contrib/prometheus

.PHONY: help
help:
	@echo "Доступные команды:"
	@echo ""
	@echo "  make compose-up          - Поднять Kafka и дождаться готовности"
	@echo "  make compose-down        - Остановить Kafka"
	@echo "  make test                - Запустить unit-тесты (ядро и contrib)"
	@echo "  make test-race           - Запустить unit-тесты с race detector"
	@echo "  make integration-test    - Запустить интеграционные тесты на локальной Kafka"
	@echo "  make vet                 - Запустить go vet (ядро, интеграционные тесты, contrib)"
	@echo "  make lint                - Запустить golangci-lint (ядро и contrib)"
	@echo "  make clean               - Остановить Kafka и удалить контейнер"

.PHONY: compose-up
compose-up:
	$(DOCKER_COMPOSE) up -d --wait

.PHONY: compose-down
compose-down:
	$(DOCKER_COMPOSE) down

.PHONY: test
test:
	go test -count=1 ./...
	@for mod in $(CONTRIB_MODULES); do \
		echo "go test $$mod"; \
		(cd $$mod && go test -count=1 ./...) || exit 1; \
	done

.PHONY: test-race
test-race:
	go test -count=1 -race ./...
	@for mod in $(CONTRIB_MODULES); do \
		echo "go test -race $$mod"; \
		(cd $$mod && go test -count=1 -race ./...) || exit 1; \
	done

.PHONY: integration-test
integration-test: compose-up
	@echo "Запускаем интеграционные тесты..."
	@status=0; \
	KAFKA_BROKERS=$(KAFKA_BROKERS) go test -tags=$(INTEGRATION_TAG) -count=1 -race -v -timeout 5m ./kafkabus_test/ || status=$$?; \
	$(DOCKER_COMPOSE) down; \
	exit $$status

.PHONY: vet
vet:
	go vet ./...
	go vet -tags=$(INTEGRATION_TAG) ./kafkabus_test/...
	@for mod in $(CONTRIB_MODULES); do \
		echo "go vet $$mod"; \
		(cd $$mod && go vet ./...) || exit 1; \
	done

.PHONY: lint
lint:
	$(GOLANGCI_LINT) run ./...
	$(GOLANGCI_LINT) run --build-tags=$(INTEGRATION_TAG) ./kafkabus_test/...
	@for mod in $(CONTRIB_MODULES); do \
		echo "golangci-lint $$mod"; \
		(cd $$mod && $(GOLANGCI_LINT) run ./...) || exit 1; \
	done

.PHONY: clean
clean:
	$(DOCKER_COMPOSE) down -v
