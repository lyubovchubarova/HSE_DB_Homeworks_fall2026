import argparse
import csv
import itertools
import platform
import sys
from time import perf_counter
import psutil
from pyspark.ml.recommendation import ALS, ALSModel
from pyspark.sql import functions as F
from src.runtime import ROOT, config, session, save_json
from src.recommend import SCHEMA, als_recommendations, build_popularity, add_fallback
from src.evaluate import rating_metrics, ranking_metrics, ranking_by_user, summarize_users


def initial_grid(c):
    return [dict(rank=rank, regParam=reg, maxIter=10)
            for rank, reg in itertools.product(c['rank'], c['regParam'])]


def choose_best(rows):
    return max(rows, key=lambda r:(r['precision_at_10'],r['full_list_coverage'],-r['fit_seconds']))


def write_measurements(rows):
    path = ROOT/'results/raw_measurements.csv'
    with path.open('w', newline='') as stream:
        writer = csv.DictWriter(stream, fieldnames=list(rows[0]), lineterminator='\n')
        writer.writeheader()
        writer.writerows(rows)


def load_parts(spark):
    train = spark.read.parquet(str(ROOT/'data/parts/split=train')).repartition(config()['partitions']).cache()
    valid = spark.read.parquet(str(ROOT/'data/parts/split=valid')).cache()
    train.count()
    valid.count()
    return train, valid


def fit_configuration(params, run_id, best=None):
    c = config()
    spark = session()
    train, valid = load_parts(spark)
    users = valid.select('userId').distinct().cache()
    users.count()
    valid_n = valid.count()
    catalog_n = spark.read.csv(str(ROOT/'data/ml-20m/movies.csv'),header=True).count()
    environment = dict(python=sys.version.split()[0], spark=spark.version, os=platform.platform(),
        logical_cpus=psutil.cpu_count(), ram_bytes=psutil.virtual_memory().total,
        master=c['master'], driver_memory=c['driver_memory'], partitions=c['partitions'],
        java=spark.sparkContext._jvm.java.lang.System.getProperty('java.version'))
    save_json(ROOT/'results/environment.json', environment)
    print(run_id, params, 'fit', flush=True)
    start = perf_counter()
    model = ALS(userCol='userId',itemCol='movieId',ratingCol='rating',
        implicitPrefs=False,seed=c['seed'],coldStartStrategy='drop',
        numUserBlocks=c['numUserBlocks'],numItemBlocks=c['numItemBlocks'],**params).fit(train)
    nusers, nitems = model.userFactors.count(), model.itemFactors.count()
    fit_seconds = perf_counter()-start
    start = perf_counter()
    predictions = model.transform(valid).cache()
    predictions.count()
    transform_seconds = perf_counter()-start
    rating = rating_metrics(predictions,valid_n)
    predictions.unpersist()
    print(run_id,'recommend',flush=True)
    start = perf_counter()
    recs = als_recommendations(model,users,train,c['candidates']).cache()
    recs.count()
    recommend_seconds = perf_counter()-start
    metrics = ranking_metrics(valid,recs,catalog_n,c['relevant_rating'])
    row = dict(run_id=run_id,**params,seed=c['seed'],implicitPrefs=False,status='ok',
        fit_seconds=fit_seconds,transform_seconds=transform_seconds,top10_seconds=recommend_seconds,
        user_factors=nusers,item_factors=nitems,
        user_factor_bytes=nusers*params['rank']*4,item_factor_bytes=nitems*params['rank']*4,
        **rating,**metrics)
    save_json(ROOT/f'results/runs/{run_id}.json',row)
    if best is None or choose_best([best,row]) is row:
        model.write().overwrite().save(str(ROOT/'data/best_model'))
        best = row
        save_json(ROOT/'results/selected.json',best)
    recs.unpersist()
    model.userFactors.unpersist()
    model.itemFactors.unpersist()
    print(run_id, 'P@10', row['precision_at_10'], 'RMSE', row['rmse'],
          'fit',fit_seconds,'recommend',recommend_seconds,flush=True)
    spark.stop()
    return row


def tune():
    c = config()
    grid = initial_grid(c)
    save_json(ROOT/'results/run_plan.json',dict(initial=grid,extend_best=c['extend_best'],
        extended_maxIter=20,seed=c['seed'],implicitPrefs=False,selection='P@10, full_list_coverage, fit_seconds'))
    rows = []
    best = None
    index = 0
    while index < len(grid):
        row = fit_configuration(grid[index], f'als_{index+1:02d}', best)
        rows.append(row)
        write_measurements(rows)
        best = choose_best(rows)
        index += 1
        if index == len(initial_grid(c)):
            ranked = sorted(rows,key=lambda r:(-r['precision_at_10'],-r['full_list_coverage'],r['fit_seconds']))
            extra = [dict(rank=r['rank'],regParam=r['regParam'],maxIter=20) for r in ranked[:c['extend_best']]]
            grid.extend(extra)
            save_json(ROOT/'results/run_plan.json',dict(initial=initial_grid(c),extended=extra,
                seed=c['seed'],implicitPrefs=False,selection='P@10, full_list_coverage, fit_seconds'))
    save_json(ROOT/'results/selected.json',best)
    print('selected',best['run_id'],flush=True)


def check_recommendations(recs, users, train):
    seen = recs.join(train.select('userId','movieId'),['userId','movieId']).count()
    duplicates = recs.groupBy('userId','movieId').count().where('count>1').count()
    bad = recs.groupBy('userId').agg(F.count('*').alias('n'),F.min('rank').alias('lo'),
        F.max('rank').alias('hi'),F.countDistinct('rank').alias('unique')).where(
            'lo!=1 OR hi!=n OR unique!=n OR n>10').count()
    outside = recs.select('userId').distinct().join(users,'userId','left_anti').count()
    result = dict(seen_movies=seen,duplicate_movies=duplicates,bad_ranks=bad,unexpected_users=outside)
    assert seen == duplicates == bad == outside == 0, result
    return result


def evaluate_test():
    import json
    c = config()
    selected = json.loads((ROOT/'results/selected.json').read_text())
    spark = session()
    train = spark.read.parquet(str(ROOT/'data/parts/split=train')).cache()
    test = spark.read.parquet(str(ROOT/'data/parts/split=test')).cache()
    train.count()
    test_n = test.count()
    users = test.select('userId').distinct().cache()
    users.count()
    movies = spark.read.csv(str(ROOT/'data/ml-20m/movies.csv'),header=True,
                           schema='movieId int,title string,genres string')
    catalog_n = movies.count()
    model = ALSModel.load(str(ROOT/'data/best_model'))
    start = perf_counter()
    predictions = model.transform(test).cache()
    predictions.count()
    transform_seconds = perf_counter()-start
    rating = rating_metrics(predictions,test_n)
    rating['transform_seconds'] = transform_seconds
    predictions.unpersist()
    popularity = build_popularity(train,c['min_popularity_count']).cache()
    pop_rows = popularity.collect()
    pop = [(r.movieId,float(r['count'])) for r in pop_rows]
    save_json(ROOT/'results/popularity.json',[r.asDict() for r in pop_rows])
    empty = spark.createDataFrame([],SCHEMA)
    history_counts = train.groupBy('userId').count().withColumnRenamed('count','history')
    groups = users.join(history_counts,'userId','left').fillna({'history':0}).withColumn('group',
        F.when(F.col('history')==0,'cold').when(F.col('history')<c['enough_history'],'rare').otherwise('enough')).cache()
    totals, coverage, group_metrics, checks = {}, {}, {}, {}
    als = None
    examples = {}
    for name in ['ALS','Popularity','ALS+fallback']:
        start = perf_counter()
        if name == 'ALS':
            recs = als_recommendations(model,users,train,c['candidates']).cache()
        elif name == 'Popularity':
            recs = add_fallback(users,train,empty,pop).cache()
        else:
            recs = add_fallback(users,train,als,pop).cache()
        recs.count()
        elapsed = perf_counter()-start
        if name == 'ALS':
            als = recs
            als_seconds = elapsed
        totals[name] = ranking_metrics(test,recs,catalog_n,c['relevant_rating'])
        totals[name]['top10_seconds'] = elapsed+(als_seconds if name=='ALS+fallback' else 0.)
        if name=='ALS+fallback':
            totals[name]['fallback_seconds'] = elapsed
        coverage[name] = {key:value for key,value in totals[name].items() if key not in
            ['precision_at_10','recall_at_10','map_at_10','top10_seconds','fallback_seconds']}
        facts = ranking_by_user(test,recs,c['relevant_rating']).join(groups,'userId').cache()
        facts.count()
        group_metrics[name] = {g:summarize_users(facts.where(F.col('group')==g))
                               for g in ['enough','rare','cold']}
        facts.unpersist()
        checks[name] = check_recommendations(recs,users,train)
        example_users = [1,2]
        examples[name] = [r.asDict() for r in recs.where(F.col('userId').isin(example_users))
                         .join(movies.select('movieId','title'),'movieId').orderBy('userId','rank').collect()]
        if name == 'ALS+fallback':
            recs.select('userId','movieId','rank','score').write.mode('overwrite').parquet(str(ROOT/'results/top10.parquet'))
            changed = recs.select('userId','movieId','rank').join(
                als.select('userId','movieId','rank'),['userId','movieId','rank'],'left_anti')
            checks['fallback_added_rows'] = changed.count()
            checks['fallback_affected_users'] = changed.select('userId').distinct().count()
        print(name,totals[name],flush=True)
        if name != 'ALS':
            recs.unpersist()
    new_user = spark.createDataFrame([(0,)],'userId int')
    new = add_fallback(new_user,train,empty,pop).cache()
    assert new.count()==10
    examples['new_user'] = [r.asDict() for r in new.join(movies.select('movieId','title'),'movieId').orderBy('rank').collect()]
    assert all(r['userId']==0 for r in examples['new_user'])
    repeat = als_recommendations(model,users.where('userId IN (1,2)'),train,c['candidates'])
    first = als.where('userId IN (1,2)')
    checks['repeat_order_differences'] = (repeat.select('userId','movieId','rank').exceptAll(
        first.select('userId','movieId','rank')).count()+first.select('userId','movieId','rank').exceptAll(
        repeat.select('userId','movieId','rank')).count())
    assert checks['repeat_order_differences']==0
    checks['new_user_list_length'] = len(examples['new_user'])
    save_json(ROOT/'results/metrics.json',dict(selected_run=selected['run_id'],rating=rating,
        ranking=totals,groups=group_metrics))
    fields = ['method','precision_at_10','recall_at_10','map_at_10','user_coverage',
              'full_list_coverage','catalog_coverage','top10_seconds']
    with (ROOT/'results/comparison.csv').open('w',newline='') as stream:
        writer = csv.DictWriter(stream,fieldnames=fields,extrasaction='ignore',lineterminator='\n')
        writer.writeheader()
        for name, result in totals.items():
            writer.writerow(dict(method=name,**result))
    save_json(ROOT/'results/coverage.json',coverage)
    save_json(ROOT/'results/recommendation_checks.json',checks)
    save_json(ROOT/'results/examples.json',examples)
    spark.stop()


if __name__ == '__main__':
    parser=argparse.ArgumentParser()
    parser.add_argument('stage', choices=['tune','test'])
    args=parser.parse_args()
    if args.stage=='tune':
        tune()
    else:
        evaluate_test()
