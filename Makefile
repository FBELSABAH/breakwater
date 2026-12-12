PYTHON ?= python3.12
ARGS ?=
ROWS ?= 100000000
TRIALS ?= 3

.PHONY: build test demo benchmark restart-demo

build:
	cargo build --release --locked

.venv/bin/python:
	$(PYTHON) -m venv .venv

.venv/.oracle-ready: tools/requirements.txt .venv/bin/python
	.venv/bin/python -m pip install -r tools/requirements.txt
	@touch $@

test: build .venv/.oracle-ready
	cargo test --release --locked
	.venv/bin/python -m unittest discover -s tests -p 'test_*.py' -v

demo: build .venv/.oracle-ready
	.venv/bin/python tools/demo.py --timeline $(ARGS)

benchmark: build .venv/.oracle-ready
	.venv/bin/python tools/demo.py --rows $(ROWS) --trials $(TRIALS) $(ARGS)

restart-demo: build .venv/.oracle-ready
	.venv/bin/python tools/restart_demo.py $(ARGS)
