import hashlib
import json

import numpy as np
import pyarrow.parquet as pq
import pytest

from src.data import prepare_data


def test_prepare_keeps_ids_and_fits_scale_on_work_only(tmp_path):
    x = np.arange(48, dtype=np.float32).reshape(6, 8)
    source = tmp_path / "source.npy"
    np.save(source, x)
    cfg = {"control_size": 2, "sample_size": 2, "seed": 42, "partitions": 2}
    result = prepare_data(source, tmp_path / "data", cfg)
    control = np.load(result["control"], allow_pickle=False)
    work = pq.read_table(result["work"]).to_pydict()
    ids = np.asarray(work["id"])
    assert set(ids).isdisjoint(control["id"])
    assert set(ids) | set(control["id"]) == set(range(6))
    expected_scale = np.sqrt(np.mean(x[ids].astype(float) ** 2))
    assert result["scale"] == pytest.approx(expected_scale)
    np.testing.assert_allclose(work["features"], x[ids] / expected_scale, rtol=1e-6)
    assert result["work_rows"] == 4
    assert len(result["sample_ids"]) == 2
    first_hash = hashlib.sha256(open(result["control"], "rb").read()).hexdigest()
    again = prepare_data(source, tmp_path / "again", cfg)
    assert again["control_sha256"] == first_hash
    profile = json.loads(open(result["profile"]).read())
    assert len(profile["features"]) == 8
    assert profile["invalid_rows"] == 0


def test_prepare_rejects_nonfinite(tmp_path):
    for value in [np.nan, np.inf, -np.inf]:
        x = np.ones((6, 8), dtype=np.float32)
        x[3, 0] = value
        np.save(tmp_path / "source.npy", x)
        with pytest.raises(ValueError, match="NaN|Inf"):
            prepare_data(tmp_path / "source.npy", tmp_path / "out", {"control_size": 2})


def test_prepare_rejects_empty_and_wrong_shape(tmp_path):
    for x in [np.empty((0, 8)), np.ones(8)]:
        np.save(tmp_path / "source.npy", x)
        with pytest.raises(ValueError):
            prepare_data(tmp_path / "source.npy", tmp_path / "out", {})
