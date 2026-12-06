from itertools import product
from pyspark.ml.classification import RandomForestClassifier


def parameter_grid(config):
    keys = ['numTrees','maxDepth','maxBins','featureSubsetStrategy']
    fixed = {key:config[key] for key in ['subsamplingRate','bootstrap','seed']}
    return [dict(zip(keys,values),**fixed) for values in product(*(config[key] for key in keys))]


def fit_forest(train, params):
    return RandomForestClassifier(featuresCol='features',labelCol='label',**params).fit(train)


if __name__ == '__main__':
    from src.experiments import main
    main('forest')
