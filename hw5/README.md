# Домашняя работа 5

K-Means на PySpark и сравнение со Spark MLlib.
Данные взяты из прошлогодней домашки по алгоритмам про kNN: 1,5 млн векторов документов, 64 координаты.

## Запуск

Нужны Python 3.12 и Java 17. В работе использованы `local[4]`, 8 разделов и 3 GiB heap JVM.
Пиковая память всех процессов — около 4,6 GiB. Данные и назначения занимают менее 1 GiB диска.

```bash
cd hw5
python3.12 -m venv .venv
.venv/bin/python -m pip install -r requirements.txt
make all PYTHON=.venv/bin/python
```

Java должна быть доступна через `JAVA_HOME` или `PATH`.
Команды по отдельности:

```bash
make prepare PYTHON=.venv/bin/python
make test PYTHON=.venv/bin/python
make experiments PYTHON=.venv/bin/python
make benchmark PYTHON=.venv/bin/python
make run PYTHON=.venv/bin/python
make plots PYTHON=.venv/bin/python
```

`prepare` скачивает [исходный NPY](https://cloud.mail.ru/public/Cu8N/zkjtQdfwv) и проверяет SHA-256.
Если файл уже есть, можно передать `SOURCE=/path/to/docs1500000.npy`.
Большие файлы хранятся вне репозитория в `~/.cache/homework05/`.
Каталог подготовленных данных меняется через `DATA_DIR=/path/to/data` во всех командах.
`run` сохраняет назначения в `DATA_DIR/predictions/`.

Исходный SHA-256: `0123540b3ac9ad5239c6154b16036dc7596219266baa52e60602dbd20d084f54`.
Контрольный набор — [results/control.npy](results/control.npy), его SHA-256:
`52c60f00ddf09d2b8538507a506c684354255f6597613e9b997e95a4f3abf425`.

## Что где лежит

- [report.md](report.md) — отчёт.
- `src/kmeans.py` — алгоритм; `src/data.py` — подготовка данных.
  В k-means++ используется обычный выбор с вероятностями по суммам D²; пример есть в отчёте.
- `src/experiments.py` — запуски; `src/metrics.py` — метрики; `src/plots.py` — графики.
- `configs/` — параметры данных и экспериментов.
- `tests/` — проверки алгоритма, подготовки и метрик. Все запускаются одной командой `make test`.
- `results/centers.json`, `results/history.csv` — основной запуск, k=2 и seed=11.
- `results/raw_measurements.csv` — все измерения; `comparison.csv` — сравнение со Spark.
- `results/elbow.csv`, `initialization.csv`, `silhouette.csv`, `stability.csv` — исследование k и старта.
- `results/data_profile.json`, `preprocessing.json`, `structure.json` — свойства данных.
- `results/runs/` — результаты отдельных запусков; `results/figures/` — графики.
- Численный пример частичных агрегатов приведён в отчёте.

`make all` пересчитывает данные, тесты, эксперименты, назначения и графики.
После новых замеров таблицы и выводы в отчёте нужно обновить.
Для другой конфигурации прежнюю папку `results/runs/` стоит сохранить отдельно.
