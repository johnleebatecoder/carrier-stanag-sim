PYTHON ?= python
ifeq ($(OS),Windows_NT)
PY := .venv/Scripts/python.exe
else
PY := .venv/bin/python
endif

.PHONY: venv install test cov demo demo-all frontend web serve ops clean

venv:
	$(PYTHON) -m venv .venv

install:
	$(PY) -m pip install -e ".[dev]"

test:
	$(PY) -m pytest

cov:
	$(PY) -m pytest --cov=carrier_sim --cov-report=term-missing

demo:
	$(PY) -m carrier_sim demo --scenario nominal_landing --log logs/sample_run.log

demo-all:
	$(PY) -m carrier_sim demo --scenario nominal_landing --log logs/nominal_landing.log
	$(PY) -m carrier_sim demo --scenario go_around --log logs/go_around.log
	$(PY) -m carrier_sim demo --scenario bolter --log logs/bolter.log
	$(PY) -m carrier_sim demo --scenario catapult_takeoff --log logs/catapult_takeoff.log
	$(PY) -m carrier_sim demo --scenario case1_pattern --log logs/case1_pattern.log

web:
	$(PY) -m carrier_sim web --scenario case1_pattern --port 8080

frontend:
	npm --prefix frontend ci
	npm --prefix frontend run build

serve:
	$(PY) -m carrier_sim serve --scenario case1_pattern --port 8080

ops:
	$(PY) -m carrier_sim serve --scenario case1_pattern --port 8080 --ops-db data/ops.db

clean:
	$(PY) -m pytest --cache-clear >/dev/null 2>&1 || true
	rm -rf .pytest_cache .coverage htmlcov
	find . -name __pycache__ -type d -prune -exec rm -rf {} +
