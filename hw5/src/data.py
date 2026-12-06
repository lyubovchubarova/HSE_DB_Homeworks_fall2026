import argparse
import hashlib
import json
from pathlib import Path
import time

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import yaml


def sha256(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for block in iter(lambda: f.read(4 * 1024 * 1024), b""):
            h.update(block)
    return h.hexdigest()


def download_data(destination, expected_hash):
    import requests
    destination = Path(destination).expanduser()
    destination.parent.mkdir(parents=True, exist_ok=True)
    if destination.exists():
        if sha256(destination) != expected_hash:
            raise ValueError("SHA-256 существующего файла не совпадает")
        return destination
    session = requests.Session()
    response = session.get("https://cloud.mail.ru/api/v2/dispatcher", timeout=30)
    response.raise_for_status()
    base = response.json()["body"]["weblink_get"][0]["url"]
    url = base.rstrip("/") + "/Cu8N/zkjtQdfwv"
    temporary = destination.with_suffix(".part")
    with session.get(url, stream=True, timeout=60) as response:
        response.raise_for_status()
        with temporary.open("wb") as f:
            for block in response.iter_content(1024 * 1024):
                f.write(block)
    if sha256(temporary) != expected_hash:
        raise ValueError("SHA-256 скачанного файла не совпадает")
    temporary.replace(destination)
    return destination


def prepare_data(source_path, output_dir, config):
    started = time.perf_counter()
    x = np.load(source_path, mmap_mode="r", allow_pickle=False)
    if x.ndim != 2 or not len(x) or not x.shape[1]:
        raise ValueError("Нужна непустая матрица признаков")
    n, d = x.shape
    control_size = config.get("control_size", 10000)
    if not 0 < control_size < n:
        raise ValueError("Неверный размер контрольного набора")
    rng = np.random.default_rng(config.get("seed", 42))
    control_ids = np.sort(rng.choice(n, control_size, replace=False))
    is_work = np.ones(n, dtype=bool)
    is_work[control_ids] = False
    sums, squares = np.zeros(d), np.zeros(d)
    minimum, maximum = np.full(d, np.inf), np.full(d, -np.inf)
    norm_min, norm_max = np.inf, 0.
    for start in range(0, n, 50000):
        block = np.asarray(x[start:start + 50000], dtype=np.float64)
        if not np.isfinite(block).all():
            raise ValueError("В данных есть NaN или Inf")
        norms = np.linalg.norm(block, axis=1)
        norm_min = min(norm_min, float(norms.min()))
        norm_max = max(norm_max, float(norms.max()))
        work = block[is_work[start:start + len(block)]]
        if len(work):
            sums += work.sum(axis=0)
            squares += (work * work).sum(axis=0)
            minimum = np.minimum(minimum, work.min(axis=0))
            maximum = np.maximum(maximum, work.max(axis=0))
    work_n = n - control_size
    scale = float(np.sqrt(squares.sum() / (work_n * d))) or 1.
    mean = sums / work_n
    std = np.sqrt(np.maximum(squares / work_n - mean * mean, 0))
    output = Path(output_dir).expanduser().resolve()
    work_dir = output / "work"
    work_dir.mkdir(parents=True, exist_ok=True)
    partitions = config.get("partitions", 8)
    for part in work_dir.glob("part-*.parquet"):
        part.unlink()
    for part, ids in enumerate(np.array_split(np.flatnonzero(is_work), partitions)):
        values = np.asarray(x[ids] / scale, dtype=np.float32)
        features = pa.FixedSizeListArray.from_arrays(pa.array(values.ravel()), d)
        table = pa.table({"id": pa.array(ids, type=pa.int64()), "features": features})
        pq.write_table(table, work_dir / f"part-{part:05d}.parquet", compression="snappy")
    control = np.empty(control_size, dtype=[("id", "<i8"), ("features", "<f4", (d,))])
    control["id"] = control_ids
    control["features"] = x[control_ids] / scale
    control_path = output / "control.npy"
    np.save(control_path, control, allow_pickle=False)
    sample_n = min(config.get("sample_size", 5000), work_n)
    sample_ids = np.sort(np.random.default_rng(43).choice(
        np.flatnonzero(is_work), sample_n, replace=False)).tolist()
    profile = {
        "rows": n, "work_rows": work_n, "control_rows": control_size,
        "dimensions": d, "partitions": partitions, "invalid_rows": 0,
        "norm_min": norm_min, "norm_max": norm_max,
        "features": [{"name": f"x_{j:02d}", "mean": float(mean[j]),
                      "std": float(std[j]), "min": float(minimum[j]),
                      "max": float(maximum[j])} for j in range(d)],
    }
    profile_path = output / "data_profile.json"
    profile_path.write_text(json.dumps(profile, indent=2))
    result = {
        "source": str(Path(source_path).resolve()), "source_sha256": sha256(source_path),
        "work": str(work_dir), "control": str(control_path), "profile": str(profile_path),
        "control_sha256": sha256(control_path), "scale": scale,
        "work_rows": work_n, "dimensions": d, "partitions": partitions,
        "sample_ids": sample_ids, "control_ids": control_ids.tolist(),
        "prepare_seconds": time.perf_counter() - started,
    }
    (output / "metadata.json").write_text(json.dumps(result, indent=2))
    return result


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--source")
    parser.add_argument("--download", action="store_true")
    parser.add_argument("--output", default=str(Path.home() / ".cache/homework05/data"))
    args = parser.parse_args()
    config = yaml.safe_load(Path("configs/data.yaml").read_text())
    if args.download:
        args.source = download_data(Path(args.output).expanduser().parent / "docs1500000.npy", config["sha256"])
    if not args.source:
        parser.error("Укажи --source или --download")
    if sha256(args.source) != config["sha256"]:
        raise ValueError("SHA-256 исходных данных не совпадает")
    result = prepare_data(args.source, args.output, config)
    Path("results").mkdir(exist_ok=True)
    Path("results/data_profile.json").write_text(Path(result["profile"]).read_text())
    Path("results/preprocessing.json").write_text(json.dumps({
        "scale": result["scale"], "fit_rows": result["work_rows"],
        "method": "x / sqrt(mean(x**2))", "source_sha256": result["source_sha256"],
        "control_sha256": result["control_sha256"],
    }, indent=2))
    import shutil
    shutil.copyfile(result["control"], "results/control.npy")
    print(json.dumps({k: result[k] for k in ["work_rows", "dimensions", "scale", "prepare_seconds"]}))


if __name__ == "__main__":
    main()
