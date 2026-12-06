# Таблицы результатов

## Данные

| Часть | Строк | Положительных | Доля класса 1 |
| --- | --- | --- | --- |
| train | 6,998,732 | 3,140,601 | 0.448739 |
| validation | 1,499,922 | 673,033 | 0.448712 |
| test | 1,501,346 | 673,902 | 0.448865 |

## Подбор SGD

| Шаг | L2 | PR-AUC, validation | Log loss, validation | Итераций | Остановка | Обучение, с |
| --- | --- | --- | --- | --- | --- | --- |
| 0.2 | 0.0 | 0.929728 | 0.348844 | 60 | max_iter | 31.69 |
| 0.2 | 0.01 | 0.929711 | 0.355325 | 60 | max_iter | 33.48 |
| 1.0 | 0.0 | 0.930125 | 0.301337 | 60 | max_iter | 33.69 |
| 1.0 | 0.01 | 0.930039 | 0.312403 | 60 | max_iter | 31.17 |
| 4.0 | 0.0 | 0.930190 | 0.298697 | 39 | validation_patience | 20.38 |
| 4.0 | 0.01 | 0.930088 | 0.310573 | 31 | validation_patience | 16.24 |

## Подбор леса

| Деревьев | maxDepth | Признаки | PR-AUC, validation | Обучение, с |
| --- | --- | --- | --- | --- |
| 10 | 4 | sqrt | 0.945648 | 7.29 |
| 10 | 4 | all | 0.876997 | 7.20 |
| 10 | 8 | sqrt | 0.984254 | 23.39 |
| 10 | 8 | all | 0.976441 | 14.99 |
| 20 | 4 | sqrt | 0.955800 | 11.60 |
| 20 | 4 | all | 0.876997 | 10.53 |
| 20 | 8 | sqrt | 0.984569 | 36.27 |
| 20 | 8 | all | 0.976535 | 34.25 |

## Параметры

| Модель | Параметры |
| --- | --- |
| Свой SGD | `{"l2": 0.0, "learning_rate": 4.0}` |
| Spark LogisticRegression | `{"elasticNetParam": 0.0, "maxIter": 100, "regParam": 0.0, "standardization": false, "tol": 1e-06}` |
| RandomForestClassifier | `{"bootstrap": true, "featureSubsetStrategy": "sqrt", "maxBins": 32, "maxDepth": 8, "numTrees": 20, "seed": 42, "subsamplingRate": 0.8}` |

## Метрики и время

| Модель | PR-AUC | ROC-AUC | Log loss | Precision | Recall | Обучение, с | Прогноз, с | Подбор целиком, с |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Свой SGD | 0.930119 | 0.944452 | 0.298825 | 0.849952 | 0.841012 | 20.26 | 0.15 | 202.42 |
| Spark LogisticRegression | 0.930138 | 0.944447 | 0.298733 | 0.850025 | 0.840713 | 2.71 | 0.22 | 10.37 |
| RandomForestClassifier | 0.984553 | 0.986494 | 0.162967 | 0.937723 | 0.924685 | 34.78 | 0.80 | 154.59 |

## Повторы

| Модель | Повтор | Обучение, с | Прогноз, с |
| --- | --- | --- | --- |
| Spark LogisticRegression | 1 | 2.710 | 0.215 |
| Spark LogisticRegression | 2 | 2.713 | 0.306 |
| Spark LogisticRegression | 3 | 2.704 | 0.219 |
| RandomForestClassifier | 1 | 35.804 | 0.796 |
| RandomForestClassifier | 2 | 34.780 | 0.811 |
| RandomForestClassifier | 3 | 34.317 | 0.772 |
| Свой SGD | 1 | 34.053 | 0.176 |
| Свой SGD | 2 | 20.159 | 0.147 |
| Свой SGD | 3 | 20.256 | 0.137 |

## Коэффициенты

| Признак | Свой SGD | Spark LR | Знак совпадает |
| --- | --- | --- | --- |
| x1 | 2.09007 | 2.14990 | да |
| x2 | -1.41776 | -1.45613 | да |
| x3 | -2.42341 | -2.48888 | да |
| x4 | 0.43554 | 0.44640 | да |
| x5 | 0.43349 | 0.44610 | да |

## Важности признаков

| Признак | Важность |
| --- | --- |
| x1 | 0.305175 |
| x2 | 0.140037 |
| x3 | 0.541365 |
| x4 | 0.007048 |
| x5 | 0.006375 |

## Пороги на validation

| Модель | Порог | Precision, validation | Recall, validation |
| --- | --- | --- | --- |
| Свой SGD | 0.3 | 0.782113 | 0.930375 |
| Свой SGD | 0.5 | 0.849732 | 0.841027 |
| Свой SGD | 0.7 | 0.906172 | 0.721072 |
| Spark LogisticRegression | 0.3 | 0.784174 | 0.928209 |
| Spark LogisticRegression | 0.5 | 0.849813 | 0.840717 |
| Spark LogisticRegression | 0.7 | 0.904998 | 0.724317 |
| RandomForestClassifier | 0.3 | 0.884982 | 0.965767 |
| RandomForestClassifier | 0.5 | 0.938018 | 0.924167 |
| RandomForestClassifier | 0.7 | 0.971394 | 0.857997 |

## Стадии Spark

| Stage ID | Стадия | Tasks | Shuffle read, MiB | Shuffle write, MiB |
| --- | --- | --- | --- | --- |
| 2650 | take at DatasetUtils.scala:186 | 8 | 0.000 | 0.000 |
| 2651 | take at DatasetUtils.scala:186 | 1 | 0.000 | 0.000 |
| 2653 | take at DecisionTreeMetadata.scala:119 | 1 | 0.000 | 0.000 |
| 2655 | aggregate at DecisionTreeMetadata.scala:125 | 8 | 0.000 | 0.000 |
| 2657 | flatMap at RandomForest.scala:1041 | 8 | 0.000 | 0.610 |
| 2658 | collectAsMap at RandomForest.scala:1056 | 5 | 0.610 | 0.000 |
| 2660 | mapPartitions at RandomForest.scala:646 | 8 | 0.000 | 0.302 |
| 2661 | collectAsMap at RandomForest.scala:665 | 8 | 0.302 | 0.000 |
| 2663 | mapPartitions at RandomForest.scala:646 | 8 | 0.000 | 0.455 |
| 2664 | collectAsMap at RandomForest.scala:665 | 8 | 0.455 | 0.000 |
| 2666 | mapPartitions at RandomForest.scala:646 | 8 | 0.000 | 0.706 |
| 2667 | collectAsMap at RandomForest.scala:665 | 8 | 0.706 | 0.000 |
| 2669 | mapPartitions at RandomForest.scala:646 | 8 | 0.000 | 1.195 |
| 2670 | collectAsMap at RandomForest.scala:665 | 8 | 1.195 | 0.000 |
| 2672 | mapPartitions at RandomForest.scala:646 | 8 | 0.000 | 2.022 |
| 2673 | collectAsMap at RandomForest.scala:665 | 8 | 2.022 | 0.000 |
| 2675 | mapPartitions at RandomForest.scala:646 | 8 | 0.000 | 3.550 |
| 2676 | collectAsMap at RandomForest.scala:665 | 8 | 3.550 | 0.000 |
| 2678 | mapPartitions at RandomForest.scala:646 | 8 | 0.000 | 6.269 |
| 2679 | collectAsMap at RandomForest.scala:665 | 8 | 6.269 | 0.000 |
| 2681 | mapPartitions at RandomForest.scala:646 | 8 | 0.000 | 10.793 |
| 2682 | collectAsMap at RandomForest.scala:665 | 8 | 10.793 | 0.000 |
