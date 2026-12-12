PYTHON ?= python3.12
export OPENBLAS_NUM_THREADS := 1
export OMP_NUM_THREADS := 1
export VECLIB_MAXIMUM_THREADS := 1
export SPARK_LOCAL_IP := 127.0.0.1
export PYTHONDONTWRITEBYTECODE := 1

.PHONY: all prepare test tune evaluate
all:
	$(MAKE) prepare
	$(MAKE) test
	$(MAKE) tune
	$(MAKE) evaluate

prepare:
	$(PYTHON) -m src.prepare

test:
	$(PYTHON) -m pytest tests -q --junitxml=results/tests.xml

tune:
	$(PYTHON) -m src.train_als tune

evaluate:
	$(PYTHON) -m src.train_als test
