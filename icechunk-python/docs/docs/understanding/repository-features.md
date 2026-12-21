---
title: Repository Features
---

# Repository Features

## Repository Status

Every Icechunk repository has a `status` that controls its availability. The status is represented by a [`RepoStatus`](../reference/index.md#icechunk.Repository.status) object with three fields:

- `availability` - either `online` (fully available for reads and writes) or `read_only` (available for reads only). See [`RepoAvailability`](../reference/index.md#icechunk.Repository).
- `set_at` - the timestamp when the status was last changed.
- `limited_availability_reason` - an optional human-readable explanation for why the repository is not fully online.

Repository status is useful for coordinating access in multi-user or production environments. For example, you might mark a repository as `read_only` during a maintenance window or data migration to prevent accidental writes.

```python
import icechunk

repo = icechunk.Repository.open(...)

# Check the current status
status = repo.status
print(status.availability)  # RepoAvailability.online

# Set the repository to read-only
repo.set_status(
    icechunk.RepoStatus(
        availability=icechunk.RepoAvailability.read_only,
        limited_availability_reason="Maintenance in progress",
    )
)
```

Icechunk enforces these flags, so creating a writable-session from a Repository marked as read-only will fail.
```python
# raises an error
session = repo.writable_session("main")
```

However note that anyone can unset the status at any time.

```python
# Restore full access
repo.set_status(
    icechunk.RepoStatus(availability=icechunk.RepoAvailability.online)
)
```

## Repository Metadata

If you manage a number of Icechunk repositories, it may be useful to classify them using metadata.
Icechunk allows you to set and retrieve arbitrary JSON-like metadata at the repository level.

```python
repo = icechunk.Repository.open(...)
repo.set_metadata(dict(test=True, team="science"))
repo.update_metadata(dict(number_of_bugs=42))
print(repo.get_metadata())
```


## Operations Log

Who changed what, and when? As repositories grow and multiple collaborators commit, branch, tag, and run maintenance tasks, it's easy to lose track of what happened. Traditional object storage gives you no history of structural changes—you'd need to build your own audit trail.

Icechunk records every repository mutation in an **operations log** (ops log). Each entry captures the operation type, a timestamp, and any relevant details like branch names or snapshot IDs. The log is ordered newest-first and covers the full lifetime of the repository.

### Reading the Log

```python exec="on" session="opslog" source="material-block" result="code"
import icechunk as ic
import zarr
import numpy as np

# Create a repository and make some changes
repo = ic.Repository.create(ic.in_memory_storage())
session = repo.writable_session("main")
root = zarr.group(session.store)
root.create_array("temperature", shape=(100,), dtype="f4")
session.commit("Add temperature array")

session = repo.writable_session("main")
arr = zarr.open_array(session.store, path="temperature")
arr[:] = np.random.randn(100).astype("f4")
session.commit("Write temperature data")

repo.create_branch("develop", repo.lookup_branch("main"))

for update in repo.ops_log():
    print(f"{update.updated_at}  {update.kind}")
```

Each entry is an [`Update`](../reference/ops.md) with three fields:

- `kind` — an [`UpdateType`](../reference/ops.md) variant describing what happened
- `updated_at` — a `datetime.datetime` timestamp (UTC, microsecond precision)
- `backup_path` — internal storage detail (you can ignore this)

### Update Types

Every repository mutation creates exactly one log entry. The `kind` field tells you what happened:

#### Commits

| Type | Fields | Triggered by |
|------|--------|-------------|
| `UpdateType.NewCommit` | `branch`, `new_snap_id` | Committing a session |
| `UpdateType.CommitAmended` | `branch`, `previous_snap_id`, `new_snap_id` | Committing with amend |
| `UpdateType.BranchMerged` | `branch`, `new_snap_id`, `source_snap_id` | Merging a branch into another |
| `UpdateType.CommitsSquashed` | `branch`, `previous_snap_id`, `new_snap_id`, `onto_snap_id` | Joining the last commits of a branch (`squash`) |
| `UpdateType.NewDetachedSnapshot` | `new_snap_id` | Flushing a session (anonymous snapshot) |

#### Branches and Tags

| Type | Fields | Triggered by |
|------|--------|-------------|
| `UpdateType.BranchCreated` | `name` | Creating a branch |
| `UpdateType.BranchDeleted` | `name`, `previous_snap_id` | Deleting a branch |
| `UpdateType.BranchReset` | `name`, `previous_snap_id` | Resetting a branch to a different snapshot |
| `UpdateType.TagCreated` | `name` | Creating a tag |
| `UpdateType.TagDeleted` | `name`, `previous_snap_id` | Deleting a tag |

#### Repository Administration

| Type | Fields | Triggered by |
|------|--------|-------------|
| `UpdateType.RepoInitialized` | — | Creating a new repository |
| `UpdateType.ConfigChanged` | — | Saving repository configuration |
| `UpdateType.MetadataChanged` | — | Setting or updating repository metadata |
| `UpdateType.RepoStatusChanged` | `status` | Changing repository status (e.g., read-only) |
| `UpdateType.FeatureFlagChanged` | `id`, `new_value` | Changing a feature flag |
| `UpdateType.GCRan` | — | Running garbage collection |
| `UpdateType.ExpirationRan` | — | Running snapshot expiration |
| `UpdateType.RepoMigrated` | `from_version`, `to_version` | Upgrading from an older format version |


## Feature Flags

Feature flags let you selectively disable operations on an Icechunk repository. This is useful for protecting production repositories from accidental modifications, like node moves on a dataset.
They are stored in the repository itself. The Icechunk library checks them for every client that opens the repository. Changes to feature flags are recorded in the [ops log](../reference/index.md#icechunk.Repository.ops_log).

Feature flags are not access control. A client with write access to the storage can bypass them. Any writer can change a flag with `set_feature_flag`.

### Listing Feature Flags

Use [`Repository.feature_flags`](../reference/index.md#icechunk.Repository.feature_flags) to inspect all flags and their current state.

```python exec="on" session="ff" source="material-block" result="code"
import icechunk as ic

repo = ic.Repository.create(ic.in_memory_storage())

for flag in repo.feature_flags():
    print(flag)
```

Each [`FeatureFlag`](../reference/config.md#icechunk.config.FeatureFlag) has the following attributes:

| Attribute         | Description                                                                 |
|-------------------|-----------------------------------------------------------------------------|
| `id`              | Numeric identifier for the flag.                                            |
| `name`            | Human-readable name (e.g. `"move_node"`).                                  |
| `default_enabled` | Whether the flag is enabled by default.                                     |
| `setting`         | The explicit user setting: `True`, `False`, or `None` (use default).        |
| `enabled`         | The effective state, taking into account both `default_enabled` and `setting`. |


### Available Flags

All flags are enabled by default on a new repository. The current set of flags is:

| Flag name                     | Controls                                                                  |
|-------------------------------|---------------------------------------------------------------------------|
| `commit`                      | Creating writable and rearrange sessions, and every commit, flush and fork. |
| `amend`                       | Commits with `Session.amend`.                                             |
| `move_node`                   | Creating rearrange sessions and committing node moves.                    |
| `rebase`                      | `Session.rebase`, and commits that rebase on a conflict.                  |
| `create_new_nodes`            | Commits that add groups or arrays.                                        |
| `delete_nodes`                | Commits that delete groups or arrays.                                     |
| `update_chunks`               | Commits that write or delete chunks of existing arrays, or resize an array so it has fewer chunks. |
| `update_array_metadata`       | Commits that change the shape or metadata of existing arrays.             |
| `update_group_metadata`       | Commits that change the metadata of existing groups.                      |
| `set_default_commit_metadata` | Commits from a repository that has default commit metadata.               |
| `rewrite_manifests`           | `Repository.rewrite_manifests`.                                           |
| `merge`                       | `Repository.merge`. Spec version 3 only.                                  |
| `squash`                      | `Repository.squash`. Spec version 3 only.                                 |
| `create_branch`               | Creating new branches.                                                    |
| `delete_branch`               | Deleting branches.                                                        |
| `reset_branch`                | `Repository.reset_branch`.                                                |
| `create_tag`                  | Creating new tags.                                                        |
| `delete_tag`                  | Deleting existing tags.                                                   |
| `garbage_collection`          | `Repository.garbage_collect`.                                             |
| `expiration`                  | `Repository.expire_snapshots`.                                            |
| `update_config`               | `Repository.save_config`.                                                 |
| `update_repository_metadata`  | `Repository.set_metadata` and `Repository.update_metadata`.               |

In this table, a commit also means a flush. A commit or flush checks the flags for its changes before it uploads data.

### Flag Interactions

Each flag guards one operation. A flag does not guard a result that a different operation can also produce:

- `reset_branch` can move a branch to any snapshot. This can remove groups, arrays and chunks. To freeze the content of a branch, also disable `reset_branch`.
- `delete_branch` followed by `create_branch` gives the same result as `reset_branch`. To block resets, disable all three flags.
- `move_node` moves a node to a new path. It does not need `create_new_nodes` or `delete_nodes`.
- `expire_snapshots` with `delete_expired_branches` or `delete_expired_tags` also needs `delete_branch` or `delete_tag`.
- Chunk writes to an array that the same session creates need only `create_new_nodes`.
- A chunk delete needs `update_chunks`, also when the chunk was never written.


### Setting Feature Flags

Use [`set_feature_flag`](../reference/index.md#icechunk.Repository.set_feature_flag) to change a flag's state:

- `False` — explicitly disable the feature.
- `True` — explicitly enable the feature (even if the default changes in a future version).
- `None` — reset to the default.

```python exec="on" session="ff" source="material-block" result="code"
# Disable node moves
repo.set_feature_flag("move_node", False)

print("Disabled flags:", [f.name for f in repo.disabled_feature_flags()])
```

Once a flag is disabled, the corresponding operation raises an error:

```python exec="on" session="ff" source="material-block" result="code"
try:
    repo.rearrange_session("main")
except ic.IcechunkError as e:
    print(f"IcechunkError: {e}")
```

Reset the flag to restore the default behavior:

```python exec="on" session="ff" source="material-block" result="code"
repo.set_feature_flag("move_node", None)

# Rearrange session and node moves work again
session = repo.rearrange_session("main")
```

### Notes

- Flag changes are persisted immediately and are visible to all clients that subsequently open the repository.
- Each flag change is recorded in the repository's ops log as a `FeatureFlagChanged` entry.
- Flags that are at their default value are not serialized, so most repositories carry no extra overhead.
