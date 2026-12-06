PYTHON ?= python3
export OPENBLAS_NUM_THREADS := 1
export OMP_NUM_THREADS := 1
export VECLIB_MAXIMUM_THREADS := 1
export SPARK_LOCAL_IP := 127.0.0.1
export MPLCONFIGDIR := $(CURDIR)/work/matplotlib
export PYTHONDONTWRITEBYTECODE := 1

.PHONY: prepare test sgd control forest benchmark report all
prepare:
	$(PYTHON) -m src.experiments prepare

test:
	$(PYTHON) -m pytest tests -q --junitxml=results/tests.xml

sgd:
	$(PYTHON) -m src.experiments sgd

control:
	$(PYTHON) -m src.experiments control

forest:
	$(PYTHON) -m src.train_random_forest

benchmark:
	$(PYTHON) -m src.experiments benchmark

report:
	$(PYTHON) -m src.experiments report

all: test
	$(PYTHON) -m src.experiments all
