.PHONY: help build up down ps logs logs-producer logs-consumer logs-dashboard scale restart clean \
       install install-dev lint format test test-cov test-unit check infra-up infra-down topics \
       prod-up prod-down prod-logs benchmark health-check backup

# ============================================================================
# Help
# ============================================================================

help: ## Show this help message
	@echo "Twitter Sentiment Analysis Pipeline"
	@echo "===================================="
	@echo ""
	@echo "Docker Commands:"
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | sort | awk 'BEGIN {FS = ":.*?## "}; {printf "\033[36m%-20s\033[0m %s\n", $$1, $$2}'

# ============================================================================
# Docker Compose — Development
# ============================================================================

build: ## Build all Docker images
	docker compose build

up: ## Start the entire pipeline (Kafka + Producer + Consumer + Dashboard)
	docker compose up -d
	@echo ""
	@echo "Pipeline starting up..."
	@echo "Dashboard will be available at: http://localhost:8501"
	@echo ""
	@echo "Run 'make logs' to follow all service logs"

down: ## Stop and remove all containers and volumes
	docker compose down -v

ps: ## Show status of all services
	docker compose ps

logs: ## Follow logs from all services
	docker compose logs -f

logs-producer: ## Follow producer logs
	docker compose logs -f producer

logs-consumer: ## Follow consumer logs
	docker compose logs -f consumer

logs-dashboard: ## Follow dashboard logs
	docker compose logs -f dashboard

scale: ## Scale consumers (usage: make scale N=3)
	docker compose up -d --scale consumer=$(N) --no-recreate

restart: ## Restart all services
	docker compose restart

clean: ## Stop everything and remove volumes and images
	docker compose down -v --rmi local
	@echo "Cleaned up all containers, volumes, and images."

# ============================================================================
# Docker Compose — Production
# ============================================================================

prod-up: ## Start production stack
	docker compose -f docker-compose.yml -f docker-compose.prod.yml up -d
	@echo "Production stack started."

prod-down: ## Stop production stack
	docker compose -f docker-compose.yml -f docker-compose.prod.yml down -v

prod-logs: ## Follow production logs
	docker compose -f docker-compose.yml -f docker-compose.prod.yml logs -f

# ============================================================================
# Infrastructure Only (for local development)
# ============================================================================

infra-up: ## Start only Kafka + Zookeeper (for local dev)
	docker compose up -d zookeeper kafka kafka-init
	@echo "Infrastructure ready. Kafka available at localhost:9092"

infra-down: ## Stop infrastructure only
	docker compose stop zookeeper kafka kafka-init
	docker compose rm -f zookeeper kafka kafka-init

topics: ## Create Kafka topics (requires running infrastructure)
	bash scripts/setup_topics.sh

# ============================================================================
# Python Development
# ============================================================================

install: ## Install production dependencies
	pip install -r requirements.txt
	python -m textblob.download_corpora

install-dev: ## Install all dependencies (production + dev)
	pip install -r requirements.txt
	pip install -r requirements-dev.txt
	python -m textblob.download_corpora

lint: ## Run linter (ruff check)
	ruff check .

format: ## Auto-format code with ruff
	ruff format .
	ruff check --fix .

format-check: ## Check formatting without modifying files
	ruff format --check .
	ruff check .

test: ## Run all tests
	pytest tests/ -v

test-cov: ## Run tests with coverage report
	pytest tests/ -v --cov=. --cov-report=term-missing --cov-report=html
	@echo ""
	@echo "HTML coverage report: htmlcov/index.html"

test-unit: ## Run only unit tests (no integration)
	pytest tests/ -v -m "not integration"

check: ## Run all checks (format + lint + test)
	@echo "Running format check..."
	ruff format --check .
	@echo "Running linter..."
	ruff check .
	@echo "Running tests..."
	pytest tests/ -v --cov=. --cov-report=term-missing
	@echo ""
	@echo "All checks passed!"

# ============================================================================
# Operations
# ============================================================================

health-check: ## Run health check against running services
	bash scripts/health_check.sh

backup: ## Backup the SQLite database
	bash scripts/backup.sh

benchmark: ## Run performance benchmarks
	bash scripts/benchmark.sh
