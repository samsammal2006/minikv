PYTHON ?= python3
export PYTHONPATH := src

.PHONY: test verify bench bench-quick clean

test:
	$(PYTHON) -m unittest discover -s tests -t . -v

# clean, byte-compile everything (syntax check), run all tests.
verify: clean
	$(PYTHON) -W error -m compileall -q src tests benchmarks scripts
	$(PYTHON) -m unittest discover -s tests -t . -v

bench:
	scripts/run_benchmarks.sh

bench-quick:
	$(PYTHON) benchmarks/bench.py --quick --json /tmp/minikv-smoke.json

clean:
	find . -name __pycache__ -type d -prune -exec rm -rf {} +
	rm -rf build dist *.egg-info src/*.egg-info .pytest_cache
