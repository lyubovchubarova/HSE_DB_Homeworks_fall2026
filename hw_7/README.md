# Домашнее задание 7

[Отчёт](report.md)

## Запуск

Нужны Python 3.12 и Java 17. Папка с JDK должна быть в `JAVA_HOME`, а её `bin` — в `PATH`.

Для данных и временных файлов Spark желательно иметь 10–12 GiB свободного места.

Из `hw_7`:

```bash
python3.12 -m venv .venv
.venv/bin/python -m pip install -r requirements.txt
make all PYTHON=.venv/bin/python
```

Команда скачивает MovieLens 20M, разбивает данные, запускает тесты, подбирает ALS
и сравнивает три метода. Итоговая таблица — `results/comparison.csv`.

Отдельные шаги в том же порядке:

```bash
make prepare PYTHON=.venv/bin/python
make test PYTHON=.venv/bin/python
make tune PYTHON=.venv/bin/python
make evaluate PYTHON=.venv/bin/python
```

Параметры — в `configs/experiment.json`. Расчёты выполнены локально на четырёх ядрах,
с 4 GiB памяти JVM и 8 разделами. При новом запуске результаты перезаписываются.

## Данные

[MovieLens 20M](https://grouplens.org/datasets/movielens/20m/): 20 000 263 оценки,
138 493 пользователя. Временное разбиение внутри пользователя — 70/15/15.
Релевантный фильм имеет оценку от 4. Популярность считается только по train.

README набора с условиями использования сохранён в `dataset/README.txt`.
Архив и исходные CSV скачиваются в `data/` и в репозиторий не входят.

## Примеры рекомендаций

Пользователь 1: в train 122 оценки. Ни один фильм из этой истории в выдачу не попал.
Ниже результат ALS с дополнением. Здесь ALS сразу дал 10 фильмов, поэтому дополнение
не понадобилось. Score — прогноз рейтинга.

| Место | movieId | Фильм | Score |
|---|---|---|---|
| 1 | 117909 | The Kiss (1900) | 4,317 |
| 2 | 77736 | Crazy Stone (Fengkuang de shitou) (2006) | 4,222 |
| 3 | 96631 | Deathstalker II (1987) | 4,192 |
| 4 | 67135 | Night Has a Thousand Eyes (1948) | 4,189 |
| 5 | 31948 | Phone Box, The (Cabina, La) (1972) | 4,186 |
| 6 | 25767 | Man Who Laughs, The (1928) | 4,147 |
| 7 | 90821 | Capricious Summer (Rozmarné léto) (1968) | 4,144 |
| 8 | 101850 | Death on the Staircase (Soupçons) (2004) | 4,126 |
| 9 | 62063 | Dead Man's Letters (Pisma myortvogo cheloveka) (1986) | 4,108 |
| 10 | 80195 | Shouting Fire: Stories from the Edge of Free Speech (2009) | 4,087 |

Новый пользователь: тестовый ID 0, которого нет в MovieLens. Истории и фактора нет,
поэтому выдаётся популярность из train. В последнем столбце — число оценок фильма,
это не прогноз рейтинга.

| Место | movieId | Фильм | Оценок в train |
|---|---|---|---|
| 1 | 296 | Pulp Fiction (1994) | 57 310 |
| 2 | 356 | Forrest Gump (1994) | 54 646 |
| 3 | 318 | Shawshank Redemption, The (1994) | 53 402 |
| 4 | 593 | Silence of the Lambs, The (1991) | 53 083 |
| 5 | 480 | Jurassic Park (1993) | 48 958 |
| 6 | 260 | Star Wars: Episode IV - A New Hope (1977) | 45 324 |
| 7 | 110 | Braveheart (1995) | 45 241 |
| 8 | 2571 | Matrix, The (1999) | 42 284 |
| 9 | 589 | Terminator 2: Judgment Day (1991) | 42 252 |
| 10 | 457 | Fugitive, The (1993) | 42 136 |

Эти списки сохранены в `results/examples.json`. Итоговые метрики и сравнение — в отчёте.
