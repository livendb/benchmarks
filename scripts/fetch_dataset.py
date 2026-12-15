#!/usr/bin/env python3
"""Download an ann-benchmarks dataset and convert it for the recall workload.

Writes <out>/<name>/{train.fbin,test.fbin,neighbors.ibin}: a little-endian
u32 row count, a u32 row width, then the rows.

    pip install h5py numpy
    python3 scripts/fetch_dataset.py dbpedia-openai-1000k-angular datasets/

Angular (cosine) datasets only: every system is measured with cosine distance.
See https://github.com/erikbern/ann-benchmarks for the list of datasets.
"""

import hashlib
import sys
import urllib.request
from pathlib import Path

import h5py
import numpy as np

BASE = "http://ann-benchmarks.com"


def write_bin(path: Path, rows: np.ndarray, dtype) -> None:
    rows = np.ascontiguousarray(rows, dtype=dtype)
    with open(path, "wb") as f:
        f.write(np.array(rows.shape, dtype="<u4").tobytes())
        f.write(rows.astype(np.dtype(dtype).newbyteorder("<")).tobytes())


def main() -> None:
    if len(sys.argv) != 3:
        sys.exit(__doc__)
    name, out = sys.argv[1], Path(sys.argv[2])
    if not name.endswith("-angular"):
        sys.exit("use an -angular (cosine) dataset")
    target = out / name
    target.mkdir(parents=True, exist_ok=True)
    hdf5 = out / f"{name}.hdf5"
    if not hdf5.exists():
        print(f"downloading {BASE}/{name}.hdf5")
        urllib.request.urlretrieve(f"{BASE}/{name}.hdf5", hdf5)
    sha = hashlib.sha256(hdf5.read_bytes()).hexdigest()
    with h5py.File(hdf5, "r") as f:
        train, test, neighbors = f["train"][:], f["test"][:], f["neighbors"][:]
    write_bin(target / "train.fbin", train, "f4")
    write_bin(target / "test.fbin", test, "f4")
    write_bin(target / "neighbors.ibin", neighbors, "u4")
    (target / "SOURCE").write_text(f"{BASE}/{name}.hdf5\nsha256 {sha}\n")
    print(f"{name}: train {train.shape}, test {test.shape}, neighbors {neighbors.shape}")
    print(f"sha256 {sha} (recorded in {target / 'SOURCE'})")


if __name__ == "__main__":
    main()
