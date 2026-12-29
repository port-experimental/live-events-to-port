.PHONY: install lint fmt test build up down e2e tf-check

install:
	python -m pip install -e '.[dev]'

lint:
	ruff check .
	ruff format --check .

fmt:
	ruff format .

test:
	pytest -q

build:
	docker build -t live-events-to-port:local .

up:
	docker compose up -d --build

down:
	docker compose down -v

e2e:
	./scripts/e2e.sh

tf-check:
	terraform -chdir=terraform/confluent fmt -check
	terraform -chdir=terraform/confluent init -backend=false -input=false
	terraform -chdir=terraform/confluent validate
