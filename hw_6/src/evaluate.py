from pyspark.sql import functions as F
from pyspark.ml.functions import vector_to_array
from pyspark.ml.evaluation import BinaryClassificationEvaluator


def predictions(frame, model, family):
    if family == 'sgd':
        a = vector_to_array(F.col('features'))
        z = F.lit(model['intercept'])
        for i,w in enumerate(model['weights']):
            z = z + F.lit(w)*a[i]
        score = F.when(z >= 0,1/(1+F.exp(-z))).otherwise(F.exp(z)/(1+F.exp(z)))
        return frame.select('id','label',score.alias('score'))
    return model.transform(frame).select('id','label',vector_to_array('probability')[1].alias('score'))


def evaluate(frame, threshold=.5):
    score = F.col('score')
    clipped = F.greatest(F.lit(1e-15),F.least(F.lit(1-1e-15),score))
    label = F.col('label')
    positive = score >= threshold
    row = frame.agg(F.count('*').alias('n'),
        F.sum(F.when(positive & (label==1),1).otherwise(0)).alias('tp'),
        F.sum(F.when(positive & (label==0),1).otherwise(0)).alias('fp'),
        F.sum(F.when(~positive & (label==1),1).otherwise(0)).alias('fn'),
        F.avg(-label*F.log(clipped)-(1-label)*F.log(1-clipped)).alias('log_loss')).first()
    if row.n == 0:
        raise ValueError('Empty evaluation set')
    evaluator = BinaryClassificationEvaluator(labelCol='label',rawPredictionCol='score',numBins=0)
    return {'PR-AUC':evaluator.setMetricName('areaUnderPR').evaluate(frame),
        'ROC-AUC':evaluator.setMetricName('areaUnderROC').evaluate(frame),
        'log_loss':float(row.log_loss),'precision':row.tp/(row.tp+row.fp) if row.tp+row.fp else 0.,
        'recall':row.tp/(row.tp+row.fn) if row.tp+row.fn else 0.,'threshold':threshold,'rows':row.n}


def threshold_table(frame, thresholds):
    result = []
    for threshold in thresholds:
        row = frame.agg(
            F.sum(F.when((F.col('score')>=threshold)&(F.col('label')==1),1).otherwise(0)).alias('tp'),
            F.sum(F.when(F.col('score')>=threshold,1).otherwise(0)).alias('predicted'),
            F.sum('label').alias('positive')).first()
        result.append(dict(threshold=threshold,precision=row.tp/row.predicted if row.predicted else 0.,
            recall=row.tp/row.positive if row.positive else 0.))
    return result
