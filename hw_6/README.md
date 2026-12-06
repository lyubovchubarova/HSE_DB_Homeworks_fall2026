# Домашнее задание 6

Сравнила три модели: свою логистическую регрессию через SGD, регрессию Spark и случайный лес.
Результаты и ответы на вопросы — в [отчёте](report.md).

## Как запустить

Нужны Python 3.12 и Java 17. Зависимости:

```bash
python3.12 -m venv .venv
.venv/bin/python -m pip install -r requirements.txt
```

Если Java не находится, нужно указать путь к JDK 17:

```bash
export JAVA_HOME=/path/to/jdk17
export PATH="$JAVA_HOME/bin:$PATH"
```

Полный запуск из папки `hw_6`:

```bash
make all PYTHON=.venv/bin/python
```

Команда создаёт данные, запускает тесты и заново обучает модели. Результаты записываются в `results/`.
При изменении сетки старые файлы запусков в `results/runs/` нужно удалить.

Можно запустить по частям, в таком порядке:

```bash
make prepare PYTHON=.venv/bin/python
make test PYTHON=.venv/bin/python
make sgd PYTHON=.venv/bin/python
make control PYTHON=.venv/bin/python
make forest PYTHON=.venv/bin/python
make benchmark PYTHON=.venv/bin/python
make report PYTHON=.venv/bin/python
```

`make report` собирает числовые таблицы в `results/summary.md` и график обучения. Разбор результатов написан отдельно в `report.md`. После новых экспериментов его нужно обновить по новой сводке.

## Данные и настройки

Данные — 10 млн строк, сгенерированных по коду семинара 9. Скачивать ничего не нужно.
Пять признаков, бинарная метка и стабильное разбиение 70/15/15 по хешу ID.
Шум используется только при создании метки, в признаки модели не входит.
Масштабирование считается только по train.

Настройки лежат в `configs/experiment.json`. Расчёты выполнены локально на четырёх ядрах,
в 8 разделах, с 4 GiB памяти для JVM. Память Python workers считается отдельно.
Основная метрика — PR-AUC, итоговый порог — 0.5. Подбор идёт по validation, сравнение — на общей тестовой части.

## Что сдавать

В этой папке есть код (`src/`), тесты (`tests/`), конфигурация, отчёт и результаты (`results/`).
Сырые замеры — `results/raw_measurements.csv`, итоговые метрики — `results/metrics.json`,
кривая обучения — `results/learning_curve.csv` и `results/figures/learning_curve.png`.
Результат тестов сохранён в `results/tests.xml`, параметры машины — в `results/environment.json`.

Для сдачи данные и временные файлы не нужны. При запуске они создаются заново.
