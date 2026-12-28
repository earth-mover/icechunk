# /// script
# requires-python = ">=3.12"
# dependencies = [
#     "icechunk",
#     "marimo",
#     "numpy",
#     "zarr",
# ]
#
# [tool.marimo.runtime]
# auto_instantiate = true
# ///
# ruff: noqa: PLR1711, B018  # marimo cells end in `return`; a bare last expression is the cell output
"""Run from this directory: `marimo edit merge_demo.py` with a dev build of icechunk,
or `marimo edit --sandbox merge_demo.py` once a released icechunk has merges."""

import marimo

__generated_with = "0.25.2"
app = marimo.App(width="medium")


@app.cell(hide_code=True)
def _():
    import sys

    import marimo as mo

    import icechunk as ic
    import zarr

    sys.path.insert(0, str(mo.notebook_dir()))
    from demo_helpers import (
        branch_view,
        branches_view,
        commit_to,
        conflict_table,
        diff_view,
        graph,
        hierarchy_shape,
        history,
        merge_view,
        peek,
        scenario,
        storage_tree,
        tips,
        try_merge,
    )

    # silence the local filesystem storage concurrency warning
    ic.set_logs_filter("error")
    return (
        branch_view,
        branches_view,
        commit_to,
        conflict_table,
        diff_view,
        graph,
        hierarchy_shape,
        history,
        ic,
        merge_view,
        mo,
        peek,
        scenario,
        storage_tree,
        tips,
        try_merge,
        zarr,
    )


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    # Branch merges in Icechunk 3

    Each section starts from a fresh repository with one commit on `main` and a branch
    created there:
    """)
    return


@app.cell(hide_code=True)
def _(hierarchy_shape, mo, scenario, tips):
    _start = scenario("experiment")
    _start_tips = tips(_start)
    mo.hstack(
        [
            mo.vstack(
                [
                    mo.md(f"**{_branch}**"),
                    mo.plain_text(hierarchy_shape(_start, _start_tips[_branch])),
                ]
            )
            for _branch in ("main", "experiment")
        ],
        widths="equal",
    )
    return


@app.cell(hide_code=True)
def _(branch_view, mo, scenario):
    _base = scenario("experiment")
    mo.vstack(
        [
            mo.md(r"""
    ## 1. Diverge, then merge

    ### The setup

    Every repository below starts from this base commit on `main`:
    """),
            branch_view(
                _base,
                _base.lookup_branch("main"),
                "**base**: what every branch starts from",
            ),
            mo.md(r"""
    `main` rewrites chunk (0, 0) and sets a title; `experiment` adds a `humidity`
    array and rewrites chunk (1, 1). Disjoint changes: no conflicts.
    """),
        ]
    )
    return


@app.cell
def _(commit_to, scenario, tips):
    repo = scenario("experiment")
    with commit_to(repo, "main", "main: recalibrate (0, 0), add a title") as _root:
        _root["temperature"][0:2, 0:3] = 20.0
        _root.attrs["title"] = "Station A"
    with commit_to(repo, "experiment", "experiment: humidity") as _root:
        _root.create_array(
            "humidity", shape=(4, 6), chunks=(2, 3), dtype="float64", fill_value=0.0
        )
    with commit_to(repo, "experiment", "experiment: rewrite (1, 1)") as _root:
        _root["temperature"][2:4, 3:6] = 30.0

    first_tips = tips(repo)
    return first_tips, repo


@app.cell(hide_code=True)
def _(branches_view, first_tips, repo):
    branches_view(
        repo,
        first_tips,
        main="chunk (0, 0) set to 20, root `title` added",
        experiment="`humidity` array added, chunk (1, 1) set to 30",
    )
    return


@app.cell
def _(repo):
    first_merge = repo.merge("experiment", into="main")
    return (first_merge,)


@app.cell(hide_code=True)
def _(first_merge, first_tips, graph, history, merge_view, mo, repo):
    # section 2 merges this id again, so it runs after this cell has rendered `repo`
    first_merge_source = repo.lookup_snapshot(first_merge).merge_source
    mo.vstack(
        [
            mo.md(
                f"Merge commit `{first_merge[:8]}`, merge source `{first_merge_source[:8]}` "
                f"(the tip of `experiment`: {first_merge_source == repo.lookup_branch('experiment')}). "
                "`main` stays linear: the experiment commits are not in its ancestry."
            ),
            mo.hstack([history(repo, "main"), history(repo, "experiment")]),
            graph(repo),
            merge_view(repo, first_tips["main"], first_merge),
        ]
    )
    return (first_merge_source,)


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## 2. Merge again

    Re-merging an already merged source brings nothing (`None`); the next merge brings
    only `experiment`'s new commit, so `main` rewriting chunk (1, 1) is no conflict.
    """)
    return


@app.cell
def _(commit_to, first_merge_source, repo, tips):
    again = repo.merge(
        first_merge_source, into="main", message="Merge experiment into main"
    )

    with commit_to(repo, "main", "main: fix (1, 1)") as _root:
        _root["temperature"][2:4, 3:6] = 25.0
    with commit_to(repo, "experiment", "experiment: fill humidity") as _root:
        _root["humidity"][:] = 0.6
        _root["humidity"].attrs["units"] = "1"

    second_tips = tips(repo)
    return again, second_tips


@app.cell(hide_code=True)
def _(branches_view, repo, second_tips):
    branches_view(
        repo,
        second_tips,
        main="since the first merge: chunk (1, 1) set to 25",
        experiment="since the first merge: `humidity` filled with 0.6, its `units` set",
    )
    return


@app.cell
def _(repo, second_tips):
    # experiment's tip as shown above, by snapshot id
    second_merge = repo.merge(
        second_tips["experiment"], into="main", message="Merge experiment into main"
    )
    return (second_merge,)


@app.cell(hide_code=True)
def _(
    again,
    diff_view,
    first_merge,
    graph,
    mo,
    peek,
    repo,
    second_merge,
    second_tips,
):
    mo.vstack(
        [
            mo.md(
                f"Merging again right after `{first_merge[:8]}`: `{again}`. "
                f"Second merge: `{second_merge[:8]}`."
            ),
            graph(repo),
            peek(repo),
            diff_view(repo, second_tips["main"], second_merge),
        ]
    )
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## 3. A conflict

    Both branches set `temperature`'s `units`, differently: without a solver the merge
    fails, lists the conflicts and leaves `main` untouched.
    """)
    return


@app.cell
def _(commit_to, scenario, tips):
    units_repo = scenario("fahrenheit")
    with commit_to(units_repo, "main", "main: kelvin") as _root:
        _root["temperature"].attrs["units"] = "K"
    with commit_to(units_repo, "fahrenheit", "fahrenheit: degF") as _root:
        _root["temperature"].attrs["units"] = "degF"

    units_tips = tips(units_repo)
    return units_repo, units_tips


@app.cell(hide_code=True)
def _(branches_view, units_repo, units_tips):
    branches_view(
        units_repo,
        units_tips,
        main="temperature `units` set to K",
        fahrenheit="temperature `units` set to degF",
    )
    return


@app.cell
def _(ic, units_repo):
    units_conflicts = []
    try:
        units_repo.merge("fahrenheit", into="main")
    except ic.MergeFailedError as _err:
        units_conflicts = _err.conflicts
    return (units_conflicts,)


@app.cell(hide_code=True)
def _(conflict_table, mo, units_conflicts, units_repo, units_tips):
    mo.vstack(
        [
            mo.md(
                f"`main` unchanged: {units_repo.lookup_branch('main') == units_tips['main']}."
            ),
            conflict_table(units_conflicts),
        ]
    )
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## 4. The basic solver

    `rivals(branch)`: both branches add a root attribute and rewrite chunks (0, 0) and
    (1, 1). `BasicMergeConflictResolver` merges the attributes and takes one side's chunks.
    """)
    return


@app.cell
def _(commit_to, scenario):
    def rivals(branch):
        repo = scenario(branch)
        with commit_to(repo, "main", "main: title, (0, 0) warmer, (1, 1) cooler") as root:
            root.attrs["title"] = "Station A"
            root["temperature"][0:2, 0:3] = 25.0
            root["temperature"][2:4, 3:6] = 5.0
        with commit_to(
            repo, branch, f"{branch}: license, (0, 0) cooler, (1, 1) warmer"
        ) as root:
            root.attrs["license"] = "CC-BY-4.0"
            root["temperature"][0:2, 0:3] = 15.0
            root["temperature"][2:4, 3:6] = 35.0
        return repo

    return (rivals,)


@app.cell
def _(rivals, tips):
    basic_repo = rivals("qc")
    basic_tips = tips(basic_repo)
    return basic_repo, basic_tips


@app.cell(hide_code=True)
def _(basic_repo, basic_tips, branches_view):
    branches_view(
        basic_repo,
        basic_tips,
        main="root `title` added, chunk (0, 0) set to 25, chunk (1, 1) set to 5",
        qc="root `license` added, chunk (0, 0) set to 15, chunk (1, 1) set to 35",
    )
    return


@app.cell
def _(basic_repo, ic):
    basic_solver = ic.BasicMergeConflictResolver(
        merge_attributes=True, on_chunk_conflict=ic.Side.Source
    )
    basic_merge = basic_repo.merge("qc", into="main", solver=basic_solver)
    return (basic_merge,)


@app.cell(hide_code=True)
def _(
    basic_merge,
    basic_repo,
    basic_tips,
    conflict_table,
    graph,
    merge_view,
    mo,
    rivals,
    try_merge,
):
    _, _, _strict_conflicts = try_merge(rivals("qc"), "qc")
    mo.vstack(
        [
            mo.md("The same branches without a solver:"),
            conflict_table(_strict_conflicts),
            mo.md(f"With the basic solver: merge commit `{basic_merge[:8]}`."),
            graph(basic_repo),
            merge_view(basic_repo, basic_tips["main"], basic_merge),
        ]
    )
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## 5. A solver in Python

    A `MergeConflictResolver` subclass: union of attributes (target wins on a shared key),
    and per colliding chunk the warmer version, read through `ctx.target` / `ctx.source`.
    """)
    return


@app.cell
def _(ic, zarr):
    class WarmerChunkWins(ic.MergeConflictResolver):
        def __init__(self):
            self.decisions = []

        def resolve_metadata(self, ctx, conflict):
            if conflict.target is None or conflict.source is None:
                return ic.MetadataResolution.Fail
            attributes = {
                **conflict.source.get("attributes", {}),
                **conflict.target.get("attributes", {}),
            }
            return ic.MetadataResolution.replace(
                {**conflict.target, "attributes": attributes}
            )

        def resolve_chunks(self, ctx, conflict):
            return ic.ChunksResolution.PerChunk

        def resolve_chunk(self, ctx, array, collision):
            target, source = (
                zarr.open_array(session.store, path=array.path.lstrip("/"), mode="r")
                .blocks[collision.coords]
                .mean()
                for session in (ctx.target, ctx.source)
            )
            pick = (
                ic.ChunkResolution.TakeSource
                if source > target
                else ic.ChunkResolution.TakeTarget
            )
            self.decisions.append(
                {
                    "array": array.path,
                    "chunk": collision.coords,
                    "target mean": target,
                    "source mean": source,
                    "pick": str(pick),
                }
            )
            return pick

    return (WarmerChunkWins,)


@app.cell
def _(rivals, tips):
    custom_repo = rivals("qc")
    custom_tips = tips(custom_repo)
    return custom_repo, custom_tips


@app.cell(hide_code=True)
def _(branches_view, custom_repo, custom_tips):
    branches_view(
        custom_repo,
        custom_tips,
        main="root `title` added, chunk (0, 0) set to 25, chunk (1, 1) set to 5",
        qc="root `license` added, chunk (0, 0) set to 15, chunk (1, 1) set to 35",
    )
    return


@app.cell
def _(WarmerChunkWins, custom_repo):
    custom_solver = WarmerChunkWins()
    custom_merge = custom_repo.merge("qc", into="main", solver=custom_solver)
    return custom_merge, custom_solver


@app.cell(hide_code=True)
def _(
    custom_merge,
    custom_repo,
    custom_solver,
    custom_tips,
    graph,
    merge_view,
    mo,
):
    mo.vstack(
        [
            mo.md(f"Merge commit `{custom_merge[:8]}`. The solver's decisions:"),
            mo.ui.table(custom_solver.decisions, selection=None),
            graph(custom_repo),
            merge_view(custom_repo, custom_tips["main"], custom_merge),
        ]
    )
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## 6. Try them all

    Each choice merges a fresh pair of `rivals` branches.
    """)
    return


@app.cell
def _(WarmerChunkWins, ic, mo):
    strategies = mo.ui.dropdown(
        options={
            "strict": lambda: None,
            "basic, source chunks win": lambda: ic.BasicMergeConflictResolver(
                merge_attributes=True, on_chunk_conflict=ic.Side.Source
            ),
            "basic, target chunks win": lambda: ic.BasicMergeConflictResolver(
                merge_attributes=True, on_chunk_conflict=ic.Side.Target
            ),
            "basic, attributes only": lambda: ic.BasicMergeConflictResolver(
                merge_attributes=True
            ),
            "python: warmer chunk wins": WarmerChunkWins,
        },
        value="strict",
        label="Solver",
    )
    strategies
    return (strategies,)


@app.cell(hide_code=True)
def _(branches_view, rivals, strategies, tips):
    rival_solver = strategies.value()
    rival_repo = rivals("rival")
    rival_tips = tips(rival_repo)
    branches_view(
        rival_repo,
        rival_tips,
        main="root `title` added, chunk (0, 0) set to 25, chunk (1, 1) set to 5",
        rival="root `license` added, chunk (0, 0) set to 15, chunk (1, 1) set to 35",
    )
    return rival_repo, rival_solver


@app.cell(hide_code=True)
def _(conflict_table, merge_view, mo, rival_repo, rival_solver, try_merge):
    _before, _merged, _conflicts = try_merge(rival_repo, "rival", solver=rival_solver)
    see_objects = mo.ui.run_button(label="See repo objects")
    mo.vstack(
        [
            mo.md(
                f"Merge commit `{_merged}`"
                if _merged
                else "**Merge failed**, `main` unchanged:"
            ),
            merge_view(rival_repo, _before, _merged or _before),
            *([conflict_table(_conflicts)] if _conflicts else []),
            see_objects,
        ]
    )
    return (see_objects,)


@app.cell(hide_code=True)
def _(mo, rival_repo, see_objects, storage_tree):
    mo.plain_text(storage_tree(rival_repo)) if see_objects.value else None
    return


if __name__ == "__main__":
    app.run()
