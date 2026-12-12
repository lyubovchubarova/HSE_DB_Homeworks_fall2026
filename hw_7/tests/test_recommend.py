from src.recommend import rank_candidates, build_popularity, add_fallback


def test_seen_removed_ranks_and_ties_repeat(spark):
    candidates = spark.createDataFrame([(1,1,6.),(1,3,5.),(1,2,5.),(1,2,5.),(1,4,4.)],
                                      'userId int,movieId int,score double')
    history = spark.createDataFrame([(1,1)],'userId int,movieId int')
    expected = [(1,2,1,5.),(1,3,2,5.),(1,4,3,4.)]
    for _ in range(2):
        rows = rank_candidates(candidates.repartition(2), history).orderBy('userId','rank').collect()
        assert [(r.userId,r.movieId,r.rank,r.score) for r in rows] == expected


def test_popularity_uses_counts_then_average(spark):
    train = spark.createDataFrame([(1,1,5.),(2,1,3.),(1,2,5.),(2,2,5.),(1,3,5.)],
                                 'userId int,movieId int,rating double')
    assert [r.movieId for r in build_popularity(train,2).collect()] == [2,1]


def test_new_user_fallback_and_short_list(spark):
    users = spark.createDataFrame([(1,),(99,)], 'userId int')
    history = spark.createDataFrame([(1,1)],'userId int,movieId int')
    als = spark.createDataFrame([(1,3,1,9.)], 'userId int,movieId int,rank int,score double')
    pop = [(i, float(30-i)) for i in range(1,16)]
    result = add_fallback(users, history, als, pop).orderBy('userId','rank').collect()
    known = [r for r in result if r.userId==1]
    new = [r for r in result if r.userId==99]
    assert len(known)==len(new)==10
    assert [r.movieId for r in known] == [3,2,4,5,6,7,8,9,10,11]
    assert [r.movieId for r in new] == list(range(1,11))
    assert [r.rank for r in new] == list(range(1,11))
    assert len(set(r.movieId for r in known))==10


def test_fallback_with_small_catalog(spark):
    users=spark.createDataFrame([(1,)],'userId int')
    history=spark.createDataFrame([(1,1)],'userId int,movieId int')
    empty=spark.createDataFrame([], 'userId int,movieId int,rank int,score double')
    rows=add_fallback(users,history,empty,[(1,3.),(2,2.)]).collect()
    assert [(r.movieId,r.rank) for r in rows]==[(2,1)]
