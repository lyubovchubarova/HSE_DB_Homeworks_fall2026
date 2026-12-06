import math
import pytest
from src.evaluate import evaluate

def test_metrics_hand_checked(spark):
    frame = spark.createDataFrame([(0.,.1),(0.,.4),(1.,.35),(1.,.8)],'label double, score double')
    result = evaluate(frame,.5)
    assert result['ROC-AUC'] == pytest.approx(.75)
    assert result['PR-AUC'] == pytest.approx(19/24)
    assert result['precision'] == 1.
    assert result['recall'] == .5
    assert result['log_loss'] == pytest.approx(-sum(map(math.log,[.9,.6,.35,.8]))/4)

def test_no_predicted_positives(spark):
    frame = spark.createDataFrame([(0.,.1),(1.,.2)],'label double, score double')
    result = evaluate(frame,.9)
    assert result['precision'] == 0.
    assert result['recall'] == 0.
