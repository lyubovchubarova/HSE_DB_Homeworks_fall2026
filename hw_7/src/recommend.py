from pyspark.sql import functions as F, Window

SCHEMA = 'userId int, movieId int, rank int, score double'


def rank_candidates(candidates, history, k=10):
    unseen = (candidates.where(F.col('score').isNotNull() & ~F.isnan('score'))
        .groupBy('userId','movieId').agg(F.max('score').alias('score'))
        .join(history.select('userId','movieId').distinct(), ['userId','movieId'], 'left_anti'))
    order = Window.partitionBy('userId').orderBy(F.desc('score'), F.asc('movieId'))
    return unseen.withColumn('rank', F.row_number().over(order)).where(F.col('rank') <= k)


def als_recommendations(model, users, history, candidates=100):
    raw = model.recommendForUserSubset(users, candidates)
    flat = raw.select('userId', F.explode('recommendations').alias('rec')).select(
        'userId', F.col('rec.movieId').alias('movieId'), F.col('rec.rating').cast('double').alias('score'))
    return rank_candidates(flat, history)


def build_popularity(train, min_count=20):
    return (train.groupBy('movieId').agg(F.count('*').alias('count'),
            F.avg('rating').alias('avg_rating')).where(F.col('count') >= min_count)
            .orderBy(F.desc('count'), F.desc('avg_rating'), 'movieId'))


def add_fallback(users, history, als, popularity, k=10):
    seen = history.groupBy('userId').agg(F.collect_set('movieId').alias('seen'))
    recs = als.groupBy('userId').agg(F.sort_array(F.collect_list(
        F.struct('rank','movieId','score'))).alias('recs'))
    frame = users.select('userId').distinct().join(seen, 'userId', 'left').join(recs, 'userId', 'left')
    pop = users.sparkSession.sparkContext.broadcast(popularity)

    def fill(rows):
        for row in rows:
            used = set(row.seen or [])
            result = []
            for rec in row.recs or []:
                if rec.movieId not in used and len(result) < k:
                    result.append((row.userId, rec.movieId, len(result)+1, float(rec.score)))
                    used.add(rec.movieId)
            for movie, score in pop.value:
                if len(result) >= k:
                    break
                if movie not in used:
                    result.append((row.userId, movie, len(result)+1, float(score)))
                    used.add(movie)
            yield from result

    return users.sparkSession.createDataFrame(frame.rdd.mapPartitions(fill), SCHEMA)
