"""Check, from Python, what the R round-trip test wrote.

Usage: python tools/roundtrip_check.py <repo_path> <expected_snapshot_id> <expected_message>

The R test writes, through pizzarr, a Zarr v3 group with an attribute `source = "R"` and a
float64 array `values` of shape (2, 3, 4) holding 1..24 in R (column-major) order, i.e.
values[i, j, k] == 1 + i + 2*j + 6*k (zero-based), then commits. This script opens the repo
with icechunk-python, checks the commit and the values, and then writes a second commit
(`int_values`, int32 arange(6) reshaped to (2, 3), branch `from-python`) for the R side to
read back. Exits non-zero on any mismatch.
"""

import sys

import numpy as np
import zarr

import icechunk


def main(repo_path: str, expected_snapshot: str, expected_message: str) -> None:
    repo = icechunk.Repository.open(icechunk.local_filesystem_storage(repo_path))
    tip = repo.lookup_branch("main")
    assert tip == expected_snapshot, f"main tip {tip} != {expected_snapshot}"
    info = next(iter(repo.ancestry(branch="main")))
    assert info.message == expected_message, info.message
    assert info.metadata.get("author") == "R", info.metadata

    session = repo.readonly_session(branch="main")
    group = zarr.open_group(session.store, mode="r")
    assert group.attrs["source"] == "R", dict(group.attrs)
    values = group["values"][:]
    i, j, k = np.indices((2, 3, 4))
    expected = (1 + i + 2 * j + 6 * k).astype("float64")
    np.testing.assert_array_equal(values, expected)
    assert group["values"].metadata.dimension_names == ("a", "b", "c")

    repo.create_branch("from-python", tip)
    session = repo.writable_session("from-python")
    group = zarr.open_group(session.store, mode="a")
    arr = group.create_array("int_values", shape=(2, 3), chunks=(1, 3), dtype="int32")
    arr[:] = np.arange(6, dtype="int32").reshape(2, 3)
    new = session.commit("from python")
    print(new)


if __name__ == "__main__":
    main(*sys.argv[1:4])
