.DEFAULT_GOAL := help
.PHONY: help setup up down reset data load day health maintain nb test test-integration lint format check clean

-include .env
export

# Two weeks around the day `utm_campaign` appears (2026-02-01), so a load also evolves the schema.
FROM ?= 2026-01-25
TO   ?= 2026-02-07
# Sail reads the files itself: ./data is mounted into its container (docker-compose.yml).
GEN  := uv run python -m clickstream_gen --out data
CLI  := uv run python -m pyspark_iceberg_maintenance

help: ## Show available targets
	@grep -hE '^[a-z-]+:.*## ' $(MAKEFILE_LIST) | awk -F':.*## ' '{printf "  %-17s %s\n", $$1, $$2}'

setup: ## Install the locked dependencies into .venv
	uv sync

.env:
	cp .env.example .env

up: .env ## Start Garage, Polaris and Sail; create the bucket and the catalog
	docker compose up -d --build --wait
	./infra/garage/init.sh
	uv run python infra/polaris/init_catalog.py

down: ## Stop the stack (data volumes are kept)
	docker compose down

reset: ## Stop the stack and DELETE its data volumes
	docker compose down -v

data: ## Write the event files of days FROM..TO with clickstream-gen (default 2026-01-25..2026-02-07)
	$(GEN) --from $(FROM) --to $(TO)

load: ## Load days FROM..TO into bronze and MERGE them into silver (or DATE=... for one day)
	$(CLI) load $(if $(DATE),--date $(DATE),--from $(FROM) --to $(TO))

day: ## Deliver one day again and load it: make day DATE=2026-02-05
	@test -n "$(DATE)" || { echo "usage: make day DATE=YYYY-MM-DD"; exit 1; }
	$(GEN) --date $(DATE)
	$(CLI) load --date $(DATE)

health: ## Files, partitions and snapshots of bronze and silver
	$(CLI) health

maintain: ## Compact silver and expire its old snapshots
	$(CLI) maintain

nb: ## Open the notebooks in marimo (needs make up)
	uv run marimo edit notebooks

test: ## Unit tests (no stack needed)
	uv run pytest -q

test-integration: ## Integration tests on the running stack (make up)
	uv run pytest -q -m integration

lint: ## Lint with ruff
	uv run ruff check .

format: ## Format with ruff
	uv run ruff format .

check: lint test ## Lint, format check and unit tests
	uv run ruff format --check .

clean: ## Remove generated data and caches
	rm -rf data .pytest_cache .ruff_cache
