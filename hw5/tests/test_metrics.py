import numpy as np
import pytest
from sklearn.metrics import adjusted_rand_score, silhouette_score

from src.metrics import silhouette, stability
from src.kmeans import assign
from src.plots import structure, control_sample


def test_silhouette_and_stability(spark):
    x = np.array([[0., 0.], [1., 0.], [2., 0.], [8., 1.], [9., 0.], [20., 1.]])
    centers = np.array([[1., 0.], [9., 0.], [20., 1.]])
    other = np.array([[0., 0.], [10., 0.]])
    rdd = spark.sparkContext.parallelize([(np.arange(6), x[:])], 2)
    labels = assign(x, centers)[0]
    expected = silhouette_score(x, labels, metric="sqeuclidean")
    assert silhouette(rdd, centers) == pytest.approx(expected, abs=1e-10)
    labels_b = assign(x, other)[0]
    assert stability(rdd, centers, other) == pytest.approx(adjusted_rand_score(labels, labels_b))
    assert stability(rdd, centers, centers) == pytest.approx(1.)


def test_single_effective_cluster_has_no_silhouette(spark):
    x = np.ones((4, 2))
    rdd = spark.sparkContext.parallelize([(np.arange(4), x)], 2)
    assert silhouette(rdd, np.ones((2, 2))) is None


def test_structure_uses_distances_and_counts():
    x = np.array([[0., 0.], [1., 0.], [10., 0.], [11., 0.]])
    centers = np.array([[.5, 0.], [10.5, 0.]])
    result = structure(x, centers, scale=1.)
    assert result["n"] == 4
    assert [r["count"] for r in result["clusters"]] == [2, 2]
    assert result["center_distance_min"] == pytest.approx(10.)
    assert result["center_radius_quantiles"]["0.5"] == pytest.approx(.5)
    assert np.isfinite(list(result["neighbor_distance_quantiles"].values())).all()


def test_structure_sample_covers_both_ends_of_sorted_control():
    control = np.empty(10000, dtype=[("features", "f8", (1,))])
    control["features"][:, 0] = np.arange(10000)
    sample = control_sample(control, 5000)
    assert 4800 < sample.mean() < 5200
    assert sample.min() < 100 and sample.max() > 9900
