.PHONY: setup up down demo test integration check
COMPOSE ?= docker compose
setup:
	python3 scripts/setup.py
up: setup
	$(COMPOSE) --profile observability up --build --wait
down:
	$(COMPOSE) --profile observability down
demo:
	python3 scripts/demo.py
test:
	cargo test --workspace --locked
integration:
	COMPOSE_COMMAND="$(COMPOSE)" python3 tests/integration.py
check:
	cargo fmt --all --check
	cargo clippy --workspace --all-targets --locked -- -D warnings
