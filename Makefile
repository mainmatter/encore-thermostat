.PHONY: setup up down demo test integration check build
ENCORE ?= encore-alpha
setup:
	python3 scripts/setup.py
up: setup
	$(ENCORE) run --ui plain
# Stops this checkout's Encore session; it retains its database data.
down:
	$(ENCORE) stop
demo:
	python3 scripts/demo.py
test:
	cargo test -p home-core --locked
	$(ENCORE) test
integration:
	ENCORE="$(ENCORE)" python3 tests/integration.py
check:
	cargo fmt --all --check
	cargo clippy --workspace --all-targets --locked -- -D warnings
	$(ENCORE) config validate
build:
	$(ENCORE) build docker --native --tag 'hearth-{name}:local'
