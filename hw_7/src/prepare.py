import hashlib
import subprocess
import zipfile
from pyspark.sql import functions as F, Window
from src.runtime import ROOT, session, save_json

URL = 'https://files.grouplens.org/datasets/movielens/ml-20m.zip'


def split_ratings(ratings):
    users = Window.partitionBy('userId')
    ordered = users.orderBy('timestamp', 'movieId')
    rows = (ratings.withColumn('n', F.count('*').over(users))
            .withColumn('position', F.row_number().over(ordered)))
    train_end = F.greatest(F.lit(1), F.expr('n * 70 DIV 100'))
    valid_end = F.greatest(train_end, F.expr('n * 85 DIV 100'))
    return rows.withColumn('split', F.when(F.col('position') <= train_end, 'train')
        .when(F.col('position') <= valid_end, 'valid').otherwise('test')).drop('n', 'position')


def check_split(parts, original_rows):
    rows = parts.count()
    duplicates = parts.groupBy('userId', 'movieId').count().where('count > 1').count()
    key = F.struct('timestamp', 'movieId')
    columns = []
    for name in ['train', 'valid', 'test']:
        columns += [F.min(F.when(F.col('split') == name, key)).alias(name+'_min'),
                    F.max(F.when(F.col('split') == name, key)).alias(name+'_max')]
    bounds = parts.groupBy('userId').agg(*columns)
    violations = bounds.where('train_min IS NULL OR train_max > valid_min OR '
        'valid_max > test_min OR train_max > test_min').count()
    result = dict(rows=rows, original_rows=original_rows, overlap_rows=duplicates,
                  order_violations=violations)
    assert rows == original_rows, result
    assert duplicates == violations == 0, result
    return result


def cold_profile(train, heldout):
    result = {}
    for column in ['userId', 'movieId']:
        values = heldout.select(column).distinct()
        total = values.count()
        cold = values.join(train.select(column).distinct(), column, 'left_anti').count()
        result[column] = dict(total=total, cold=cold, fraction=cold/total if total else 0.)
    return result


def download():
    data = ROOT / 'data'
    data.mkdir(exist_ok=True)
    archive = data / 'ml-20m.zip'
    if not archive.exists():
        subprocess.run(['curl','-fL','--retry','3',URL,'-o',str(archive)], check=True)
    expected = subprocess.check_output(['curl','-fsSL',URL+'.md5'], text=True).split()[-1]
    with archive.open('rb') as stream:
        actual = hashlib.file_digest(stream, 'md5').hexdigest()
    assert actual == expected, 'Неверная контрольная сумма MovieLens'
    with zipfile.ZipFile(archive) as source:
        for name in ['ratings.csv', 'movies.csv', 'README.txt']:
            source.extract('ml-20m/'+name, data)
    (ROOT / 'dataset').mkdir(exist_ok=True)
    (ROOT / 'dataset/README.txt').write_bytes((data/'ml-20m/README.txt').read_bytes())
    save_json(ROOT/'dataset/source.json', dict(url=URL, md5=actual))


def prepare():
    download()
    spark = session()
    ratings = spark.read.csv(str(ROOT/'data/ml-20m/ratings.csv'), header=True,
        schema='userId int, movieId int, rating float, timestamp long')
    original_rows = ratings.count()
    assert original_rows == 20000263
    parts = split_ratings(ratings).repartition(8).cache()
    checks = check_split(parts, original_rows)
    parts.write.mode('overwrite').partitionBy('split').parquet(str(ROOT/'data/parts'))
    train = parts.where("split='train'")
    totals = parts.groupBy('split').agg(F.count('*').alias('rows'),
        F.countDistinct('userId').alias('users'), F.countDistinct('movieId').alias('movies'),
        F.sum((F.col('rating') >= 4).cast('long')).alias('relevant_rows'))
    profile = {'parts': {r.split:r.asDict() for r in totals.collect()}, 'checks': checks}
    all_users = parts.select('userId').distinct().count()
    profile['users'] = all_users
    for name in ['valid', 'test']:
        heldout = parts.where(F.col('split') == name)
        profile[name+'_missing_users'] = all_users-heldout.select('userId').distinct().count()
        profile[name+'_cold'] = cold_profile(train, heldout)
    history = train.groupBy('userId').count()
    profile['history'] = history.agg(F.min('count').alias('min'),
        F.max('count').alias('max'), F.avg('count').alias('mean')).first().asDict()
    example = [r.asDict() for r in parts.where('userId=1').orderBy('timestamp','movieId').collect()]
    save_json(ROOT/'results/split_profile.json', profile)
    save_json(ROOT/'results/split_example.json', example)
    print(profile, flush=True)
    spark.stop()


if __name__ == '__main__':
    prepare()
