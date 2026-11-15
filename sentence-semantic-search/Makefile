SHELL := /bin/sh

.PHONY: help setup test dev local down logs clean pipeline-create pipeline-update pipeline-get pipeline-delete

help:
	@echo "make dev    Build and run the API"
	@echo "make local  Run only the API locally on port 8008"
	@echo "make test   Install development packages and run tests"
	@echo "make down   Stop Docker containers"
	@echo "make logs   Follow API logs"
	@echo "make pipeline-create  Create or update the hybrid search pipeline"
	@echo "make pipeline-update  Update the hybrid search pipeline weights"
	@echo "make pipeline-get     Show the hybrid search pipeline"
	@echo "make pipeline-delete  Delete the hybrid search pipeline"

setup:
	uv sync --extra dev

test: setup
	uv run pytest -q

dev:
	docker compose up --build

local: setup
	uv run uvicorn sentence_search.main:app --reload --host 0.0.0.0 --port 8008

down:
	docker compose down

logs:
	docker compose logs -f api

pipeline-create: setup
	uv run python manage_hybrid_search_pipeline.py create

pipeline-update: setup
	uv run python manage_hybrid_search_pipeline.py update

pipeline-get: setup
	uv run python manage_hybrid_search_pipeline.py get

pipeline-delete: setup
	uv run python manage_hybrid_search_pipeline.py delete

clean:
	docker compose down
