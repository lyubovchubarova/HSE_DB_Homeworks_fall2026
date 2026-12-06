PYTHON ?= python3
SOURCE ?=
DATA_DIR ?= $(HOME)/.cache/homework05/data
export OPENBLAS_NUM_THREADS := 1
export OMP_NUM_THREADS := 1
export VECLIB_MAXIMUM_THREADS := 1
export SPARK_LOCAL_IP := 127.0.0.1

.PHONY: prepare test run experiments benchmark plots all

prepare:
	$(PYTHON) -m src.data $(if $(SOURCE),--source "$(SOURCE)",--download) --output "$(DATA_DIR)"

test:
	$(PYTHON) -m pytest tests -q

run:
	$(PYTHON) -m src.experiments run --data "$(DATA_DIR)"

experiments:
	$(PYTHON) -m src.experiments selection --data "$(DATA_DIR)"

benchmark:
	$(PYTHON) -m src.experiments benchmark --data "$(DATA_DIR)"

plots:
	$(PYTHON) -m src.plots --data "$(DATA_DIR)"

all: prepare test experiments benchmark run plots
