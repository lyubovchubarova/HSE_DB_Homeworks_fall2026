import math
from pyspark.sql import functions as F, Window


def rating_metrics(predictions, original_rows):
    usable = predictions.where(F.col('prediction').isNotNull() & ~F.isnan('prediction') &
                               (F.abs('prediction') < float('inf')))
    error = F.col('prediction')-F.col('rating')
    row = usable.agg(F.count('*').alias('n'), F.sum(error*error).alias('sse'),
                    F.sum(F.abs(error)).alias('sae')).first()
    n = row.n
    return dict(rmse=math.sqrt(row.sse/n) if n else None, mae=row.sae/n if n else None,
                original_rows=original_rows, predicted_rows=n, dropped_rows=original_rows-n,
                dropped_fraction=(original_rows-n)/original_rows if original_rows else 0.)


def ranking_by_user(truth, recommendations, relevant_rating=4.):
    users = truth.select('userId').distinct()
    relevant = truth.where(F.col('rating') >= relevant_rating).select('userId','movieId').distinct()
    total = relevant.groupBy('userId').count().withColumnRenamed('count','relevant')
    recs = recommendations.join(users, 'userId', 'inner')
    hits = recs.join(relevant.withColumn('hit',F.lit(1)),['userId','movieId'],'left').fillna({'hit':0})
    window = Window.partitionBy('userId').orderBy('rank').rowsBetween(Window.unboundedPreceding,0)
    hits = hits.withColumn('cum_hits',F.sum('hit').over(window))
    stats = hits.groupBy('userId').agg(F.count('*').alias('length'), F.sum('hit').alias('hits'),
        F.sum(F.col('hit')*F.col('cum_hits')/F.col('rank')).alias('ap_sum'))
    return (users.join(total,'userId','left').join(stats,'userId','left')
        .fillna({'relevant':0,'length':0,'hits':0,'ap_sum':0.})
        .withColumn('precision',F.col('hits')/10.)
        .withColumn('recall',F.when(F.col('relevant')>0,F.col('hits')/F.col('relevant')))
        .withColumn('ap',F.when(F.col('relevant')>0,F.col('ap_sum')/F.least(F.lit(10),F.col('relevant')))))


def summarize_users(facts):
    row = facts.agg(F.count('*').alias('users'), F.sum((F.col('relevant')==0).cast('long')).alias('none'),
        F.avg('precision').alias('p'), F.avg('recall').alias('r'), F.avg('ap').alias('ap'),
        F.sum((F.col('length')>0).cast('long')).alias('covered'),
        F.sum((F.col('length')==10).cast('long')).alias('full')).first()
    n = row.users
    return dict(users=n, users_without_relevant=row.none or 0,
        precision_at_10=row.p, recall_at_10=row.r, map_at_10=row.ap,
        users_with_recommendations=row.covered or 0, users_with_full_list=row.full or 0,
        user_coverage=row.covered/n if n else None, full_list_coverage=row.full/n if n else None,
        users_without_list=n-(row.covered or 0), users_with_short_list=(row.covered or 0)-(row.full or 0))


def ranking_metrics(truth, recommendations, catalog_size, relevant_rating=4.):
    result = summarize_users(ranking_by_user(truth, recommendations, relevant_rating))
    movies = recommendations.join(truth.select('userId').distinct(),'userId').select('movieId').distinct().count()
    result.update(recommended_movies=movies,catalog_movies=catalog_size,
                  catalog_coverage=movies/catalog_size if catalog_size else 0.)
    return result
