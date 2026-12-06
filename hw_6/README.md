# Домашнее задание 6

[Отчёт](report.md)

## Запуск

Нужны Python 3.12 и Java 17.

```bash
python3.12 -m venv .venv
.venv/bin/python -m pip install -r requirements.txt
make all PYTHON=.venv/bin/python
```

Если Java не находится, в `JAVA_HOME` нужно указать папку с JDK 17 и добавить её `bin` в `PATH`.

Отдельные шаги запускаются из `hw_6` в таком порядке:

```bash
make prepare PYTHON=.venv/bin/python
make test PYTHON=.venv/bin/python
make sgd PYTHON=.venv/bin/python
make control PYTHON=.venv/bin/python
make forest PYTHON=.venv/bin/python
make benchmark PYTHON=.venv/bin/python
make report PYTHON=.venv/bin/python
```

Каждый запуск заново считает выбранный этап и записывает результат в `results/`.
При изменении сетки нужно удалить старые запуски из `results/runs/`.
`make report` обновляет таблицы и график. Текст `report.md` обновляется вручную.

## Данные

10 млн строк, сгенерированных по коду семинара 9: пять признаков и бинарная метка.
Разбиение 70/15/15 по хешу ID. Масштабирование — только по train.

Параметры — в `configs/experiment.json`. Считала локально на четырёх ядрах,
в 8 разделах, с 4 GiB памяти для JVM.
