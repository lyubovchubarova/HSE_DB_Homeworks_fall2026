from src.prepare import split_ratings, check_split


def test_temporal_split_and_short_histories(spark):
    rows = [(1, i, 4., i//2) for i in range(1,21)]
    rows += [(2, 1, 3., 1), (3, 1, 2., 1), (3, 2, 5., 1)]
    frame = spark.createDataFrame(rows, "userId int, movieId int, rating double, timestamp long")
    parts = split_ratings(frame)
    counts = {(r.userId,r.split):r['count'] for r in parts.groupBy('userId','split').count().collect()}
    assert counts == {(1,'train'):14,(1,'valid'):3,(1,'test'):3,(2,'train'):1,(3,'train'):1,(3,'test'):1}
    result = check_split(parts, len(rows))
    assert result['rows'] == 23
    assert result['overlap_rows'] == 0
    assert result['order_violations'] == 0
    assert parts.where("userId=1 AND movieId=14").first().split == 'train'
    assert parts.where("userId=1 AND movieId=15").first().split == 'valid'


def test_split_rounding_is_exact(spark):
    frame=spark.createDataFrame([(1,i,4.,i) for i in range(90)],
                                'userId int,movieId int,rating double,timestamp long')
    counts={r.split:r['count'] for r in split_ratings(frame).groupBy('split').count().collect()}
    assert counts=={'train':63,'valid':13,'test':14}
