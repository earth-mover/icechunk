"""Setup and display helpers for merge_demo.py."""

import tempfile
import textwrap
from contextlib import contextmanager
from pathlib import Path

import marimo as mo
import numpy as np

import icechunk as ic
import zarr

BASE = np.full((4, 6), 10.0)

# storage directory of every repository made by `new_repo`, by `id(repo)`
STORAGE_DIRS: dict[int, Path] = {}


def new_repo():
    """An empty spec version 3 repository on the local filesystem."""
    path = tempfile.mkdtemp(prefix="ic3-merge-")
    repo = ic.Repository.create(ic.local_filesystem_storage(path), spec_version=3)
    STORAGE_DIRS[id(repo)] = Path(path)
    return repo


def human_size(size):
    for unit in ("B", "KiB", "MiB"):
        if size < 1024 or unit == "MiB":
            return f"{size} {unit}" if unit == "B" else f"{size:.1f} {unit}"
        size /= 1024


def count_files(count):
    return f"{count} file" if count == 1 else f"{count} files"


def storage_tree(repo, max_entries=6):
    """A `tree`-like listing of the files in `repo`'s storage directory, with sizes.
    Directories with more than `max_entries` entries show their first few and a count
    of the rest."""
    root = STORAGE_DIRS[id(repo)]

    def total(path):
        files = [f for f in path.rglob("*") if f.is_file()]
        return len(files), sum(f.stat().st_size for f in files)

    def label(path):
        if path.is_dir():
            count, size = total(path)
            return f"{path.name}/  ({count_files(count)}, {human_size(size)})"
        return f"{path.name}  {human_size(path.stat().st_size)}"

    def lines(directory, prefix):
        entries = sorted(directory.iterdir(), key=lambda p: (p.is_file(), p.name))
        shown = entries if len(entries) <= max_entries else entries[: max_entries - 1]
        hidden = len(entries) - len(shown)
        for i, entry in enumerate(shown):
            last = i == len(shown) - 1 and not hidden
            yield prefix + ("└── " if last else "├── ") + label(entry)
            if entry.is_dir():
                yield from lines(entry, prefix + ("    " if last else "│   "))
        if hidden:
            yield prefix + f"└── … {hidden} more"

    count, size = total(root)
    return "\n".join(
        [f"{root}  ({count_files(count)}, {human_size(size)})", *lines(root, "")]
    )


@contextmanager
def commit_to(repo, branch, message):
    """Yields the root group of a writable session on `branch`, then commits it."""
    session = repo.writable_session(branch)
    yield zarr.open_group(session.store, mode="a")
    session.commit(message)


def scenario(branch):
    """A repository with a base commit on main (a 4x6 temperature array in 2x3 chunks)
    and `branch` created at it."""
    repo = new_repo()
    with commit_to(repo, "main", "base: temperature") as root:
        temperature = root.create_array(
            "temperature",
            shape=(4, 6),
            chunks=(2, 3),
            dtype="float64",
            fill_value=0.0,
            dimension_names=("y", "x"),
        )
        temperature[:] = BASE
        temperature.attrs["units"] = "degC"
    repo.create_branch(branch, repo.lookup_branch("main"))
    return repo


def tips(repo):
    """The snapshot id at the tip of every branch."""
    return {branch: repo.lookup_branch(branch) for branch in repo.list_branches()}


def try_merge(repo, source, solver=None):
    """Merges `source` into main: (main's tip before, merge commit id or None, unresolved conflicts)."""
    before = repo.lookup_branch("main")
    try:
        return before, repo.merge(source, into="main", solver=solver), []
    except ic.MergeFailedError as err:
        return before, None, err.conflicts


def graph(repo):
    return mo.Html(repo.ancestry_graph()._repr_svg_())


def nodes(repo, snapshot_id):
    """Every node of the hierarchy at `snapshot_id`, by absolute path."""
    root = zarr.open_group(repo.readonly_session(snapshot_id=snapshot_id).store, mode="r")
    return {
        "/": root,
        **{f"/{name}": node for name, node in root.members(max_depth=None)},
    }


def history(repo, branch):
    return mo.ui.table(
        [
            {
                "snapshot": snap.id[:8],
                "message": snap.message,
                "merge source": (snap.merge_source or "")[:8],
            }
            for snap in repo.ancestry(branch=branch)
        ],
        selection=None,
        label=branch,
    )


def conflict_table(conflicts):
    return mo.ui.table(
        [
            {
                "path": c.path,
                "cause": str(c.cause),
                "side": "" if c.side is None else str(c.side),
                "chunks": "" if c.chunk_count is None else f"{c.chunk_count}: {c.chunks}",
            }
            for c in conflicts
        ],
        selection=None,
    )


def peek(repo, branch="main"):
    root = zarr.open_group(repo.readonly_session(branch).store, mode="r")
    temperature = root["temperature"]
    return mo.vstack(
        [
            mo.md(
                f"**{branch}** · arrays `{sorted(root.array_keys())}` · "
                f"root attrs `{dict(root.attrs)}` · temperature attrs `{dict(temperature.attrs)}`"
            ),
            mo.plain_text(np.array2string(temperature[:], precision=1)),
        ]
    )


def describe(path, node):
    attrs = ", ".join(f"{k}={v!r}" for k, v in node.attrs.items())
    if not isinstance(node, zarr.Array):
        return f"{path}  {attrs}"
    shape = "x".join(map(str, node.shape))
    chunks = "x".join(map(str, node.chunks))
    values = np.array2string(node[:], precision=1, floatmode="fixed", max_line_width=120)
    return f"{path}  {node.dtype} {shape}, chunks {chunks}  {attrs}\n" + textwrap.indent(
        values, "    "
    )


def hierarchy_shape(repo, snapshot_id):
    """A `tree`-like outline of the hierarchy at `snapshot_id`: groups, and arrays
    with dtype, shape and chunks."""
    root = zarr.open_group(repo.readonly_session(snapshot_id=snapshot_id).store, mode="r")

    def label(name, node):
        attrs = ", ".join(f"{k}={v!r}" for k, v in node.attrs.items())
        if isinstance(node, zarr.Array):
            shape = "x".join(map(str, node.shape))
            chunks = "x".join(map(str, node.chunks))
            name = f"{name}  {node.dtype} {shape}, chunks {chunks}"
        return f"{name}  {attrs}" if attrs else name

    def lines(group, prefix):
        members = sorted(group.members(), key=lambda member: member[0])
        for i, (name, node) in enumerate(members):
            last = i == len(members) - 1
            if isinstance(node, zarr.Group):
                name = f"{name}/"
            yield prefix + ("└── " if last else "├── ") + label(name, node)
            if isinstance(node, zarr.Group):
                yield from lines(node, prefix + ("    " if last else "│   "))

    return "\n".join([label("/", root), *lines(root, "")])


def branch_view(repo, snapshot_id, title):
    """The hierarchy at `snapshot_id`: attributes, and each array's shape, chunks and values."""
    found = nodes(repo, snapshot_id)
    text = "\n".join(describe(path, found[path]) for path in sorted(found))
    return mo.vstack([mo.md(title), mo.plain_text(text)])


def branches_view(repo, branch_tips, **captions):
    """`branch_view` of each branch in `captions`, side by side."""
    return mo.hstack(
        [
            branch_view(repo, branch_tips[branch], f"**{branch}**: {caption}")
            for branch, caption in captions.items()
        ],
        widths="equal",
    )


def diff_view(repo, before, after):
    """What a merge changed on main: `repo.diff` from `before` to `after`."""
    changes = repo.diff(from_snapshot_id=before, to_snapshot_id=after)
    return mo.vstack(
        [
            mo.md("**What the merge changed on main** (`repo.diff`):"),
            mo.Html(changes._repr_html_())
            if not changes.is_empty()
            else mo.md("No changes."),
        ]
    )


def merge_view(repo, before, after):
    """`branch_view` of main before and after a merge, side by side, and the diff
    between them."""
    return mo.vstack(
        [
            mo.hstack(
                [
                    branch_view(repo, before, "**main** before"),
                    branch_view(repo, after, "**main** after"),
                ],
                widths="equal",
            ),
            diff_view(repo, before, after),
        ]
    )
