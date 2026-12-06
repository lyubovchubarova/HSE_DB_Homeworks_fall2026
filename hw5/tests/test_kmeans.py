import numpy as np
import pytest

from src.kmeans import fit, local_fit, score, predict, aggregate, add_states, update_centers, assign


def blocks(spark, x, partitions=2):
    ids = np.arange(len(x), dtype=np.int64)
    parts = [(ids[ix], x[ix]) for ix in np.array_split(ids, partitions) if len(ix)]
    return spark.sparkContext.parallelize(parts, partitions)


def test_weighted_choice_uses_d2_probabilities(spark):
    from src.kmeans import weighted_id
    weights = spark.sparkContext.parallelize([
        (np.array([0, 1]), np.array([1., 3.])),
        (np.array([2, 3]), np.array([2., 4.])),
    ], 2)

    class Choice:
        def __init__(self, point_seed):
            self.point_seed = point_seed
            self.probabilities = []

        def choice(self, n, p):
            self.probabilities.append(p)
            return 1

        def integers(self, high):
            return self.point_seed

    for seed, expected in [(0, 3), (2, 2)]:
        rng = Choice(seed)
        assert weighted_id(weights, rng) == expected
        np.testing.assert_allclose(rng.probabilities[0], [.4, .6])
        reordered = weights.map(lambda row: (row[0][::-1], row[1][::-1]))
        assert weighted_id(reordered, Choice(seed)) == expected
    zero = spark.sparkContext.parallelize([(np.arange(4), np.zeros(4))], 2)
    assert weighted_id(zero, Choice(0)) is None


def test_matches_local(spark):
    x = np.array([[0., 0.], [2., 0.], [10., 0.], [12., 0.]])
    initial = x[[0, 2]]
    local = local_fit(x, 2, initial_centers=initial)
    np.testing.assert_allclose(local.centers, [[1., 0.], [11., 0.]])
    assert local.wcss == pytest.approx(4.)
    for partitions in [1, 3]:
        rdd = blocks(spark, x, partitions)
        model = fit(rdd, 2, initial_centers=initial)
        np.testing.assert_allclose(model.centers, local.centers, atol=1e-10)
        assert model.wcss == pytest.approx(local.wcss)
        assert score(rdd, model.centers)[0].sum() == len(x)
        predictions = predict(rdd, model.centers)
        expected = [0, 0, 1, 1]
        assert predictions.count() == len(x)
        assert predictions.filter(lambda row: row[1] != expected[row[0]]).count() == 0
        assert all(row["count"] == len(x) for row in model.history)
        assert np.all(np.diff([r["WCSS"] for r in model.history]) <= 1e-8)


def test_distributed_seed_and_identical_points(spark):
    for init in ["random", "k-means++"]:
        rdd = blocks(spark, np.ones((12, 3)))
        a = fit(rdd, 3, seed=7, init=init)
        b = fit(rdd, 3, seed=7, init=init)
        np.testing.assert_array_equal(a.centers, b.centers)
        assert a.wcss == pytest.approx(0., abs=1e-10)
        x = np.random.default_rng(42).normal(size=(30, 3))
        for partitions in [1, 3]:
            rdd = blocks(spark, x, partitions)
            a = fit(rdd, 3, seed=7, init=init)
            b = fit(rdd, 3, seed=7, init=init)
            np.testing.assert_allclose(a.centers, b.centers, atol=1e-9)


def test_distributed_empty_cluster(spark):
    model = fit(blocks(spark, np.array([[0.], [2.]])), 2,
                initial_centers=np.array([[0.], [100.]]))
    assert model.wcss == pytest.approx(2.)
    np.testing.assert_array_equal(model.centers, [[1.], [100.]])


def test_distributed_bad_input(spark):
    sc = spark.sparkContext
    with pytest.raises(ValueError, match="пуст"):
        fit(sc.parallelize([], 2), 1)
    for value in [np.nan, np.inf]:
        with pytest.raises(ValueError, match="NaN|Inf"):
            fit(blocks(spark, np.array([[value]]), 1), 1)


def test_distributed_one_cluster_and_max_iter(spark):
    x = np.array([[0.], [2.], [4.]])
    model = fit(blocks(spark, x), 1)
    np.testing.assert_allclose(model.centers, [[2.]])
    assert model.wcss == pytest.approx(8.)
    limited = fit(blocks(spark, x), 1, initial_centers=x[:1], max_iter=1, tol=0.)
    assert limited.stop_reason == "max_iter"


def test_prediction_keeps_ids(spark, tmp_path, monkeypatch):
    rdd = spark.sparkContext.parallelize([(np.array([41, 12]), np.array([[0.], [9.]]))], 1)
    summary = predict(rdd, np.array([[0.], [10.]])).map(lambda row: row[0]).sum()
    assert summary == 53
    from src.experiments import run_one
    monkeypatch.chdir(tmp_path)
    metadata = dict(work_rows=2, dimensions=1, source_sha256="test")
    config = dict(max_iter=5, tol=1e-4, partitions=1, threads=2)
    for _ in range(2):
        run_one(None, rdd, rdd, metadata, config, stage="smoke", k=2, seed=11,
                implementation="own", init="random")
    files = list((tmp_path / "results/runs").glob("*.json"))
    assert [p.name for p in files] == ["smoke_own_random_k2_seed11_r1.json"]


def test_zero_d2_fallback_does_not_depend_on_row_order(spark):
    ids = np.arange(6)
    x = (ids % 2).astype(float).reshape(-1, 1)
    order = np.array([3, 4, 0, 2, 1, 5])
    a = spark.sparkContext.parallelize([(ids, x)], 1)
    b = spark.sparkContext.parallelize([(ids[order], x[order])], 1)
    first = fit(a, 3, seed=7)
    second = fit(b, 3, seed=7)
    np.testing.assert_array_equal(first.centers, second.centers)


def test_partial_aggregates_example():
    centers = np.array([[0., 0.], [10., 10.]])
    a = np.array([[0., 0.], [2., 0.], [10., 10.]])
    b = np.array([[0., 2.], [10., 12.], [12., 10.]])
    first, second = aggregate(a, centers), aggregate(b, centers)
    for state, count, sums, wcss in [
        (first, [2, 1], [[2., 0.], [10., 10.]], [4., 0.]),
        (second, [1, 2], [[0., 2.], [22., 22.]], [4., 8.]),
    ]:
        np.testing.assert_array_equal(state[0], count)
        np.testing.assert_array_equal(state[1], sums)
        np.testing.assert_allclose(state[2], wcss)
    merged = add_states(first, second)
    np.testing.assert_array_equal(merged[0], [3, 3])
    np.testing.assert_array_equal(merged[1], [[2., 2.], [32., 32.]])
    assert merged[0].sum() == 6
    np.testing.assert_allclose(merged[2], [8., 8.])
    assert merged[2].sum() == pytest.approx(16.)
    new = update_centers(merged[0], merged[1], centers)
    np.testing.assert_allclose(new, [[2/3, 2/3], [32/3, 32/3]])
    after = assign(np.vstack([a, b]), new)[1].sum()
    assert after == pytest.approx(32/3, abs=1e-12)
    np.testing.assert_allclose(aggregate(np.vstack([a, b]), new)[2], [16/3, 16/3])
    assert after < merged[2].sum()



def test_ties_and_iteration_limit():
    labels, distances = assign(np.array([[1.]]), np.array([[0.], [2.]]))
    assert labels.tolist() == [0]
    assert distances.tolist() == [1.]
    model = local_fit(np.array([[0.], [2.], [10.], [12.]]), 2,
                      initial_centers=np.array([[0.], [2.]]), max_iter=1, tol=0.)
    assert model.stop_reason == "max_iter"
    assert model.n_iter == 1
