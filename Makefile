# Local commands for the sales analytics pipeline.
# Lint covers the Python package and tests. Databricks notebooks run in a workspace.

PYTHON_BOOTSTRAP ?= python3
VENV ?= .venv
PYTHON := $(VENV)/bin/python
IMAGE ?= sales-analytics

export PYTHONPATH := $(CURDIR)

.DEFAULT_GOAL := help

.PHONY: help setup install lint test run clean docker-build docker-run docker-test

help:
	@echo "setup, install   Create .venv and install pinned dependencies"
	@echo "lint             Run ruff on the local package and tests"
	@echo "test             Run pytest (sets up the venv first if needed)"
	@echo "run              Run the pipeline on data/sample"
	@echo "clean            Remove output files and caches"
	@echo "docker-build     Build the $(IMAGE) image"
	@echo "docker-run       Build and run the pipeline in Docker"
	@echo "docker-test      Build and run pytest in Docker"

setup install:
	$(PYTHON_BOOTSTRAP) -m venv $(VENV)
	$(PYTHON) -m pip install --upgrade pip
	$(PYTHON) -m pip install -r requirements.txt -r requirements-dev.txt

$(VENV)/bin/python:
	$(MAKE) setup

lint: $(VENV)/bin/python
	$(PYTHON) -m ruff check python tests run_pipeline.py

test: $(VENV)/bin/python
	$(PYTHON) -m pytest

run: $(VENV)/bin/python
	$(PYTHON) run_pipeline.py

clean:
	rm -rf output .pytest_cache .ruff_cache
	find . -type d -name __pycache__ -prune -exec rm -rf {} +

docker-build:
	docker build -t $(IMAGE) .

docker-run: docker-build
	docker run --rm -v "$(CURDIR)/output:/app/output" $(IMAGE)

docker-test: docker-build
	docker run --rm $(IMAGE) pytest -q
