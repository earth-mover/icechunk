"""Regenerate tests/testthat/fixtures with icechunk-python and xarray.

Usage: python tools/make_fixtures.py [output_dir]

Writes `<output_dir>/repo`, a local-filesystem Icechunk repository with:

- commit 1 on main: dataset with `temperature` (float32, dims time/lat/lon,
  shape (4, 3, 5), chunks (2, 3, 5)) plus coordinates
- tag `v1` pointing at commit 1
- branch `dev` created from commit 1
- commit 2 on main: temperature[0, 0, 0] set to -1 and attribute `version = 2`

Values are deterministic: temperature = arange(60).reshape(4, 3, 5) * 0.5
(float32), so tests can hard-code them.
"""

import shutil
import sys
from pathlib import Path

import numpy as np
import xarray as xr

import icechunk


def main(out: Path) -> None:
    repo_path = out / "repo"
    if repo_path.exists():
        shutil.rmtree(repo_path)
    repo_path.parent.mkdir(parents=True, exist_ok=True)

    storage = icechunk.local_filesystem_storage(str(repo_path))
    repo = icechunk.Repository.create(storage)

    temperature = (np.arange(60, dtype="float32").reshape(4, 3, 5) * 0.5).astype(
        "float32"
    )
    ds = xr.Dataset(
        {"temperature": (("time", "lat", "lon"), temperature, {"units": "degC"})},
        coords={
            "time": np.arange(4, dtype="int64"),
            "lat": np.array([10.0, 20.0, 30.0]),
            "lon": np.arange(5, dtype="float64") * 2.0,
        },
        attrs={"title": "icechunk-r fixture", "version": 1},
    )
    session = repo.writable_session("main")
    ds.to_zarr(
        session.store,
        zarr_format=3,
        consolidated=False,
        encoding={"temperature": {"chunks": (2, 3, 5)}},
    )
    first = session.commit("first commit", metadata={"author": "make_fixtures.py"})
    repo.create_tag("v1", first)
    repo.create_branch("dev", first)

    session = repo.writable_session("main")
    ds2 = ds.copy(deep=True)
    ds2["temperature"][0, 0, 0] = -1.0
    ds2.attrs["version"] = 2
    ds2.to_zarr(
        session.store,
        zarr_format=3,
        consolidated=False,
        mode="w",
        encoding={"temperature": {"chunks": (2, 3, 5)}},
    )
    second = session.commit("second commit")

    print(f"first={first}")
    print(f"second={second}")


if __name__ == "__main__":
    main(Path(sys.argv[1]) if len(sys.argv) > 1 else Path("tests/testthat/fixtures"))
