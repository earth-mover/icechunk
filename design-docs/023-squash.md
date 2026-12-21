# Squash commits in Icechunk 3

Issue: [#2677](https://github.com/earth-mover/icechunk/issues/2677).
Related: [#2243](https://github.com/earth-mover/icechunk/issues/2243),
[#2121](https://github.com/earth-mover/icechunk/issues/2121),
[#2193](https://github.com/earth-mover/icechunk/issues/2193),
[Branch merges in Icechunk 3](./021-merge.md).

A squash joins the last commits of a branch into one commit. The user gives
that commit a message that describes the whole series.

For example, an ingest pipeline writes 40 batch commits to `main`. After the
last batch, the user joins them into one commit, "Ingest 2026-12".

A squash is separate from expiration. A squash has no date cutoff, and it does
not release old data. Its purpose is a clean history.

A squash is separate from a merge. A merge adds a commit to a target branch. A
squash replaces commits that are already on the branch.

A blockquote that starts with `ic[...]` is a requirement. The id in the
brackets is stable: code and tests refer to it.

## Goals

- Join the last commits of a branch into one commit, as git does.
- Let the user give the message and the metadata of the joined commit.
- Make the squash atomic. A reader of the branch sees the old history or the
  joined commit, and never a state between them.
- Make the cost depend on the length of the series. The cost does not depend
  on the size of the repository.
- Never change the id of a commit outside the series.
- Never break a tag or a branch that points into the series.
- Never let a later merge import again, without a report, the changes that the
  series merged from another branch.

A squash is available in Icechunk 3 repositories only.

Not goals: a guarantee that a squash deletes the data of the old commits.
Expiration and garbage collection stay separate steps.

## The model

A squash has a branch and a commit `onto`:

- **`onto`** is the commit below the joined commit: a branch, a tag or a
  snapshot id.
- The **series** is each commit after `onto`, up to the tip of the branch.

`onto` selects the series. A squash does not take a count of commits. The
series always ends at the branch tip.

A squash adds exactly one commit to the branch: the joined commit `Q`. `Q`
replaces the series.

```
Before:   … ── M ── T1 ── T2 ── T3     main

After:    … ── M ── Q                  main
               └── T1 ── T2 ── T3      (no branch follows these)
```

Here `onto` is `M` and the series is `T1`, `T2`, `T3`.

- `Q` is a new commit with a new id, as in git. It does not keep the id of the
  last commit of the series.
- `Q` has the content of the old tip. The parent of `Q` is `onto`.
- `Q` shares every page with the old tip, so the squash writes one small
  object. It copies no chunk.
- `Q` has the kind `Commit`.
- `ancestry` of the branch gives `Q`, then `onto`, then the commits below
  `onto`.
- One update of the repo info adds `Q` and moves the branch.
- The squash does not remove the old commits. See
  [The old commits](#the-old-commits).

The requirements on the inputs:

> ic[squash.version.v3-only]
> A squash MUST fail in a repository that is not at spec version 3.

> ic[squash.onto.ancestor]
> `onto` MUST be an ancestor of the branch tip over parent links, and it MUST
> NOT be the tip.

The squash walks the parent links from the tip down to `onto`. The walk fails
at a commit whose generation is not above the generation of `onto`. Such a
commit cannot descend from `onto`.

The requirements on `Q`:

> ic[squash.result.one-commit]
> A squash MUST add exactly one commit `Q` and MUST move the branch to `Q`.

> ic[squash.result.new-id]
> `Q` MUST have an id that no other snapshot of the repository has.

> ic[squash.result.content]
> `Q` MUST have the same nodes, chunk refs and indexes as the old tip. The
> squash MUST NOT copy a chunk.

> ic[squash.result.parent]
> The parent of `Q` MUST be `onto`.

> ic[squash.result.message]
> The message of `Q` MUST be the message that the user gives. The metadata of
> `Q` MUST be the metadata that the user gives, over the default commit
> metadata of the repository.

> ic[squash.result.timestamp]
> The timestamp of `Q` MUST be later than the timestamp of the old tip.

> ic[squash.result.generation]
> The generation of `Q` MUST be the generation of the old tip plus one.

> ic[squash.series.one]
> A series of one commit MUST be valid. The entry of `Q` MUST then have the
> links that an amend without changes gives.

### The old commits

A squash adds the entry of `Q` and moves its own branch. It changes no other
entry and no other ref:

> ic[squash.old.entries-kept]
> A squash MUST NOT edit or remove the entry of a snapshot other than `Q`.

> ic[squash.old.refs-kept]
> A squash MUST NOT change a tag, or a branch other than the squashed branch.

A tag or a branch that points into the series keeps the old commits and their
history, as in git. An old commit that no ref and no link reaches is in the
same state as an amended commit. Garbage collection removes it by the same
rules.

## Merge links

`Q` replaces the whole series, so it takes the merge links of the series. A
later merge then does not import the same changes again.

The squash collects, from each commit of the series, its merge source and its
merged ancestors.

> ic[squash.links.merge-source]
> The merge source of `Q` MUST be the merge source of the newest merge commit
> in the series. If the series has no merge commit, `Q` MUST have no merge
> source.

> ic[squash.links.merged-ancestors]
> Each other collected id MUST be a merged ancestor of `Q`, with two
> exceptions: an id equal to `onto` and an id equal to the merge source of `Q`
> MUST be dropped. The merged ancestors MUST have no duplicates and MUST ascend
> by snapshot id.

> ic[squash.links.history-mark]
> `Q` MUST have the `history_may_be_missing` mark if and only if a commit of
> the series has it.

> ic[squash.links.lower-generation]
> Each link of `Q` MUST be at a lower generation than `Q`.

The last rule follows from the others. A link of a commit in the series is
below that commit. That commit is at or below the old tip. So the catalog
checks the generation of `Q` against the old tip only.

One pure function implements the first three rules: `squashed_links` in
`icechunk-format` (`v3/squash_links.rs`).

For example, `X` and `Y` are merge commits in the series:

```
          ┌── S1 ─── S2 ─── S3 ─── S4 ─── S5    new_model
          │                 ┆             ┆
… ─── M ──┴── T1 ─── T2 ─── X ──── T3 ─── Y     main
```

After `squash("main", onto=M)`, `Q` has the merge source `S5` and the merged
ancestor `S3`. A later merge of `new_model` into `main` brings only the commits
after `S5`.

## Known limit

Another branch can hold a commit of the series. It starts at that commit, or
it merged that commit before the squash. After the squash, that branch has an
old commit behind it, and the squashed branch does not.

A later merge between the two branches then cannot use a commit of the series
as its merge base. The merge has one of these results:

- It fails as a criss-cross.
- It finds an older merge base and reports conflicts for changes that both
  branches already have.
- It finds an older merge base and succeeds. A change that the two branches
  have in the same form gives no conflict.

The third result has a silent case. The series makes a change and then reverts
it, and the other branch has only the change. The merge base has neither, so
the merge brings the change back without a report.

For example, `T1` adds the array `/bad`, `T3` deletes it, and the branch `dev`
starts at `T2`. After `squash("main", onto=M)`, a merge of `dev` into `main`
adds `/bad` again. Git gives the same result after a squash.

An amend has the same limit: see
[Merge base](./021-merge.md#merge-base) in the merge design. The first version
documents the limit and does not solve it.

- A branch that merged a commit of the series has the same fix as a
  criss-cross. Reset that branch to before its merge commit and merge again.
- Merge a branch that starts in the series before the squash.

Do not squash commits that another branch starts from or has merged.

## Concurrent changes

The squash checks its inputs on the current repo info. Then it writes the
snapshot of `Q`. Then it makes one update to the repo info. That update does
all the checks again on the repo info that it replaces.

> ic[squash.concurrent.atomic]
> A squash MUST add the entry of `Q` and move the branch in one update of the
> repo info.

> ic[squash.concurrent.retry]
> If the repo info changed and the branch tip did not, the squash MUST try its
> update again.

> ic[squash.concurrent.tip-moved]
> If the branch tip moved, the squash MUST fail with a conflict and MUST NOT
> write to the branch.

> ic[squash.concurrent.onto-lost]
> If `onto` is no longer an ancestor of the tip, the squash MUST fail.

- The squash does not retry on a new tip, and it does not rebase. The caller
  decides to try again.
- An expiration that ran in between can remove `onto`.
- A squash that fails leaves the snapshot of `Q` without an entry. Garbage
  collection removes it, as it does for a commit that fails.

## Repo info

- The format of the snapshot entry does not change.
- The ops log records a squash as an update of its own,
  `CommitsSquashedUpdate`. An amend continues to record `CommitAmendedUpdate`.

> ic[squash.ops-log.update]
> The ops log MUST record a squash as a `CommitsSquashedUpdate` with the branch
> (`branch`), the old tip (`previous_snap_id`), the joined commit
> (`new_snap_id`) and `onto` (`onto_snap_id`).

> ic[squash.ops-log.v2-refused]
> The Icechunk 2 repo info MUST refuse to store a `CommitsSquashedUpdate`.

- In the Icechunk 3 ops log, the update is op kind 18. Its payload is: branch,
  previous snapshot id, new snapshot id, onto snapshot id. The table of op
  kinds in `v3.fbs` has this row.
- The Icechunk 2 repo info refuses `BranchMergedUpdate` in the same way.
- An expiration or a garbage collection can run at the same time as a squash.
  For its removal plan, the update adds `new_snap_id` in place of the previous
  tip, as an amend does. `op_effect` returns `Replaced` for the two updates.
- A removal plan starts over when it removes that previous tip. The new
  snapshot shares its pages with that tip.

In the catalog, an amend and a squash are one path. An amend is a squash where
`onto` is the parent of the tip. They differ in the feature flag that they
check and in the ops log update that they record.

## API

```python
repo.squash(
    branch,              # the branch whose last commits are joined
    onto,                # branch, tag or snapshot id: the commit below the joined commit
    *,
    message,             # required
    metadata=None,       # over the repository's default commit metadata
) -> str                 # id of the joined commit
```

- `onto` resolves as the `source` of `merge` does. It is the name of a branch,
  else of a tag, else a snapshot id.
- `message` is required. A squash does not build a default message from the
  messages of the series.
- `squash_async` is the async form.
- The Rust API is `Repository::squash`. It takes `onto` as a `VersionInfo` and
  returns the `SnapshotId` of the joined commit.

For example:

```python
before = repo.lookup_branch("main")
for batch in batches:
    session = repo.writable_session("main")
    write(session, batch)
    session.commit(f"batch {batch.name}")

repo.squash("main", onto=before, message="Ingest 2026-12")
```

### Feature flags

A squash has a flag of its own: `squash`, id 23, spec version 3 only, enabled
by default. It does not use the `amend` flag. Design doc
[013](./013-feature-flags.md) holds the list of flags.

> ic[squash.flags.checked]
> A squash MUST check the flags `commit` and `squash`, and
> `set_default_commit_metadata` when default commit metadata is set. It MUST
> NOT check `amend` or the content flags.

The content flags are `create_new_nodes`, `delete_nodes`, `update_chunks`,
`update_array_metadata` and `update_group_metadata`. The squash brings no
change that the series did not already pass.

To protect the history of a repository, disable `amend`, `squash` and
`reset_branch`.

### Errors

> ic[squash.errors.onto-not-found]
> If `onto` does not resolve, or the repo info has no entry for it, the squash
> MUST fail with the existing not-found error for a ref or a snapshot.

> ic[squash.errors.onto-invalid]
> If `onto` is the tip, or `onto` has an entry and is not an ancestor of the
> tip over parent links, the squash MUST fail with an invalid-input error that
> gives the branch and `onto`.

The invalid-input error is `InvalidSquashOnto` in Rust. Python raises
`InvalidInputError` with the kind `invalid-squash-onto`.

The other errors are the errors of `merge`:

- The repository is not at spec version 3.
- The repository is read-only or not modifiable.
- A required feature flag is disabled.
- The branch tip moved: the existing `Conflict` error, with the expected tip
  and the actual tip.

## Alternatives considered

The design is a repository operation, `repo.squash`. It writes `Q` and makes
one repo info update. It is the smallest change that gives an atomic squash.
The user cannot add data changes in the same step.

The design does not use these alternatives:

- **A session operation** (`session.amend(message, onto=M)`). The changes of
  the session and the series become one commit. It needs more rules, for
  rearrange sessions and for rebase. It uses the same catalog change as the
  repository operation, so a later version can add it.
- **The operations that exist**: `reset_branch("main", M)`, then
  `merge(T3, into="main")`. These are two updates, so a reader can see `main`
  at `M` between them. The result is a merge commit with an edge to `T3`. A
  squash gives a plain commit.

## Not in the first version

- A squash of a series in the middle of a branch.
- A squash that also adds data changes from a session:
  `session.amend(..., onto=...)`.
- A fix for the known limit. One option: `Q` keeps a link to the old tip, so
  every merge base stays reachable. The cost is that the old commits stay until
  an expiration releases them.
- A squash in the JS binding and in the CLI. The JS binding does not expose
  `merge` on the repository.
