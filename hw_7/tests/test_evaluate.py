import math
import pytest
from src.evaluate import ranking_metrics, rating_metrics


def test_metrics_include_missing_and_no_relevant(spark):
    truth=spark.createDataFrame([(1,1,4.),(1,2,5.),(2,3,4.),(3,4,3.)],
                               'userId int,movieId int,rating double')
    recs=spark.createDataFrame([(1,1,1,5.),(1,9,2,4.),(1,2,3,3.),(3,8,1,3.)],
                              'userId int,movieId int,rank int,score double')
    m=ranking_metrics(truth,recs,10)
    assert m['precision_at_10']==pytest.approx(.2/3)
    assert m['recall_at_10']==pytest.approx(.5)
    assert m['map_at_10']==pytest.approx((1+2/3)/4)
    assert m['users']==3 and m['users_without_relevant']==1
    assert m['user_coverage']==pytest.approx(2/3)
    assert m['full_list_coverage']==0
    assert m['catalog_coverage']==pytest.approx(.4)
    assert m['recommended_movies']==4


def test_rating_metrics_drop_nan(spark):
    pred=spark.createDataFrame([(4.,3.),(2.,2.),(5.,float('nan'))], 'rating double,prediction double')
    m=rating_metrics(pred,3)
    assert m['rmse']==pytest.approx(math.sqrt(.5))
    assert m['mae']==pytest.approx(.5)
    assert m['predicted_rows']==2 and m['dropped_rows']==1
    assert m['dropped_fraction']==pytest.approx(1/3)
