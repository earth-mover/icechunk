import datetime
import itertools
import json
import operator
import sys
import textwrap
from collections.abc import Iterator
from dataclasses import dataclass, fields
from functools import partial
from typing import Any, Literal, Self, cast

import numpy as np
import pytest
from packaging.version import Version

import icechunk
import icechunk as ic
import zarr
from zarr.core.buffer import Buffer, default_buffer_prototype

pytest.importorskip("hypothesis")
pytest.importorskip("xarray")

import copy

import hypothesis.extra.numpy as npst
import hypothesis.strategies as st
import pytest
from hypothesis import assume, event, note
from hypothesis.stateful import (
    Bundle,
    RuleBasedStateMachine,
    consumes,
    initialize,
    invariant,
    multiple,
    precondition,
    rule,
)

import zarr.testing.strategies as zrst
from icechunk import (
    IcechunkError,
    Repository,
    RepositoryConfig,
    SnapshotInfo,
    Storage,
)
from icechunk.testing import LatencyStorage
from icechunk.testing.invariants import assert_ancestry_invariants
from icechunk.testing.strategies import draw_older_than, repository_configs
from zarr.testing.stateful import SyncStoreWrapper

# JSON file contents, keep it simple
simple_text = st.text(zrst.zarr_key_chars, min_size=1, max_size=5)
simple_attrs = st.dictionaries(
    simple_text,
    st.integers(min_value=-10_000, max_value=10_000),
    max_size=5,
)

# Branches/tags are stored as files at ``refs/<name>``.  On case-insensitive
# file systems (macOS APFS default), 'T' and 't' collide.
ref_name_text = simple_text.map(lambda x: x.lower() if sys.platform == "darwin" else x)

DEFAULT_BRANCH = "main"
INITIAL_SNAPSHOT = "1CECHNKREP0F1RSTCMT0"


#########
# TODO: port to Zarr


class NewSyncStoreWrapper(SyncStoreWrapper):
    def list_prefix(self, prefix: str) -> list[str]:  # type: ignore[override]
        return self._sync_iter(self.store.list_prefix(prefix))


#####

MAX_TEXT_SIZE = 120


def has_lone_surrogates(doc: bytes) -> bool:
    try:
        json.dumps(json.loads(doc), ensure_ascii=False).encode()
    except UnicodeEncodeError:
        return True
    return False


keys = st.lists(zrst.node_names, min_size=1, max_size=4).map("/".join)
metadata_paths = keys.map(lambda x: x + "/zarr.json")
v3_array_metadata = zrst.array_metadata(
    zarr_formats=st.just(3),
    array_shapes=partial(
        npst.array_shapes, max_dims=4, min_side=1, max_side=5
    ),  # set min_side to one
    attributes=simple_attrs,
).map(lambda x: x.to_buffer_dict(prototype=default_buffer_prototype())["zarr.json"])
# ic3 intentionally rejects zarr.json with lone surrogates, which Python's json writes
# as `\ud800`-style escapes
v3_array_metadata = v3_array_metadata.filter(
    lambda buf: not has_lone_surrogates(buf.to_bytes())
)


# The ic.UpdateType cass has `updated_at` and `backup_path`, which we do not care about
# from the perspective of the model. So we define some simpler classes for the purposes of checking
@dataclass
class UpdateModel:
    ictype = ic.UpdateType

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, ic.Update) or not isinstance(other.kind, self.ictype):
            return NotImplemented
        return all(
            getattr(self, f.name) == getattr(other.kind, f.name)
            for f in fields(self)
            # we check ictype with isinstance above
            if f.name != "ictype"
        )


@dataclass(eq=False)
class RepoInitializedUpdateModel(UpdateModel):
    ictype = ic.UpdateType.RepoInitialized


@dataclass(eq=False)
class ConfigChangedUpdateModel(UpdateModel):
    ictype = ic.UpdateType.ConfigChanged


@dataclass(eq=False)
class MetadataChangedUpdateModel(UpdateModel):
    ictype = ic.UpdateType.MetadataChanged


@dataclass(eq=False)
class FeatureFlagChangedUpdateModel(UpdateModel):
    ictype = ic.UpdateType.FeatureFlagChanged
    id: int
    new_value: bool | None


@dataclass(eq=False)
class GCRanUpdateModel(UpdateModel):
    ictype = ic.UpdateType.GCRan


@dataclass(eq=False)
class ExpirationRanUpdateModel(UpdateModel):
    ictype = ic.UpdateType.ExpirationRan


@dataclass(eq=False)
class RepoMigratedUpdateModel(UpdateModel):
    ictype = ic.UpdateType.RepoMigrated
    from_version: int
    to_version: int


@dataclass(eq=False)
class TagCreatedUpdateModel(UpdateModel):
    ictype = ic.UpdateType.TagCreated
    name: str


@dataclass(eq=False)
class TagDeletedUpdateModel(UpdateModel):
    ictype = ic.UpdateType.TagDeleted
    name: str
    previous_snap_id: str


@dataclass(eq=False)
class BranchCreatedUpdateModel(UpdateModel):
    ictype = ic.UpdateType.BranchCreated
    name: str


@dataclass(eq=False)
class BranchDeletedUpdateModel(UpdateModel):
    ictype = ic.UpdateType.BranchDeleted
    name: str
    previous_snap_id: str


@dataclass(eq=False)
class BranchResetUpdateModel(UpdateModel):
    ictype = ic.UpdateType.BranchReset
    name: str
    previous_snap_id: str


@dataclass(eq=False)
class NewCommitUpdateModel(UpdateModel):
    ictype = ic.UpdateType.NewCommit
    branch: str
    new_snap_id: str


@dataclass(eq=False)
class CommitAmendedUpdateModel(UpdateModel):
    ictype = ic.UpdateType.CommitAmended
    branch: str
    previous_snap_id: str
    new_snap_id: str


@dataclass(eq=False)
class CommitsSquashedUpdateModel(UpdateModel):
    ictype = ic.UpdateType.CommitsSquashed
    branch: str
    previous_snap_id: str
    new_snap_id: str
    onto_snap_id: str


@dataclass
class ExpireInfo:
    expired_snapshots: set[str]
    deleted_branches: set[str]
    deleted_tags: set[str]


@dataclass
class CommitModel:
    id: str
    written_at: datetime.datetime
    store: dict[str, Any]
    parent_id: str | None

    @classmethod
    def from_snapshot_and_store(cls, snap: SnapshotInfo, store: dict[str, Any]) -> Self:
        return cls(
            id=snap.id, written_at=snap.written_at, parent_id=snap.parent_id, store=store
        )


@dataclass
class TagModel:
    commit_id: str
    # message: str | None


class Model:
    def __init__(self, **kwargs: Any) -> None:
        self.store: dict[str, Any] = {}

        self.spec_version = 1  # will be overwritten on `@initialize`
        self.initial_spec_version = 1  # will be overwritten on `@initialize`

        self.metadata: dict[str, Any] = {}

        self.initial_snapshot_id: str | None = None
        self.changes_made: bool = False

        self.HEAD: str | None = None
        self.branch: str | None = None

        # we maintain a list of `commits` == snapshots in repo object file
        # and `ondisk_snaps` = commits + expired_snaphsots
        # expired snapshots are removed from the repo object file and can be garbage collected
        self.commits: dict[str, CommitModel] = {}
        self.ondisk_snaps: dict[str, CommitModel] = {}
        self.tags: dict[str, TagModel] = {}
        self.branch_heads: dict[str, str] = {}
        self.deleted_tags: set[str] = set()

        # Mirror of each snapshot's `pruned_ancestor_tx_logs` repo field.
        # Keyed by snapshot id. The field lives only on the repo info, so
        # entries exist only for snapshots in `commits`.
        self.pruned_ancestor_tx_logs: dict[str, list[str]] = {}

        # These snapshots predate a V1->V2 migration. V1 does not pair
        # every snapshot with a tx log. The file invariants exempt them.
        self.v1_era_snapshots: set[str] = set()

        self.ops_log: list[UpdateModel] = []
        self.migrated: bool = False
        # An upgrade to spec version 3 converted the snapshots and didn't switch: GC
        # and expiration are disabled, and the metadata holds their earlier values.
        self.upgrade_converted: bool = False
        # The repository was upgraded to spec version 3 and still has its Icechunk 2
        # files: `delete_icechunk_2_files` hasn't run.
        self.icechunk_2_files: bool = False

        # a tag once created, can never be recreated even after expiration
        self.created_tags: set[str] = set()

    def initialize(self, *, snap: ic.SnapshotInfo) -> None:
        HEAD = snap.id
        self.initial_snapshot_id = HEAD
        self.commits[HEAD] = CommitModel.from_snapshot_and_store(snap, {})
        self.ondisk_snaps[HEAD] = self.commits[HEAD]
        self.HEAD = HEAD
        self.create_branch(DEFAULT_BRANCH, HEAD)
        self.checkout_branch(DEFAULT_BRANCH)
        self.ops_log = [RepoInitializedUpdateModel()]

    def __repr__(self) -> str:
        return textwrap.dedent(f"""
        <Model branch: {self.branch!r}, HEAD: {self.HEAD!r}, changes_made: {self.changes_made!r}>
        Branches: {tuple(self.branch_heads.keys())!r}
        Tags: {tuple(self.tags.keys())!r}""").strip("\n")

    def __setitem__(self, key: str, value: Buffer) -> None:
        # Icechunk doesn't overwrite docs with the same value
        # and we need to keep `changes_made` in sync.
        # Icechunk checks after decoding the metadata to rust Structs so we must do the same.
        # Different byte strings can decode to the same json dict (order of user attributes may be different)
        if key in self.store and json.loads(self.store[key].to_bytes()) == json.loads(
            value.to_bytes()
        ):
            note(f"skipping setting {key!r}, value is unchanged")
            return
        self.changes_made = True
        self.store[key] = value

    def __getitem__(self, key: str) -> Buffer:
        return cast(Buffer, self.store[key])

    def get(self, key: str) -> Buffer | None:
        return self.store.get(key)

    def delete_doc(self, key: str) -> None:
        if key in self.store:
            del self.store[key]
            self.changes_made = True

    def upgrade(self, dry_run: bool) -> None:
        if not dry_run:
            # only reachable snapshots are migrated over
            self.commits = {
                k: v for k, v in self.commits.items() if k in self.reachable_snapshots()
            }
            # The ops log now contains synthetic entries with synthetic ordering
            # reconstructed from the snapshot graph, so we skip exact comparison after migration.
            self.ops_log = [RepoMigratedUpdateModel(self.spec_version, 2)]
            self.migrated = True
            self.spec_version = 2
            # V1 does not pair every snapshot with a tx log, so the file
            # invariants exempt everything that predates the migration.
            self.v1_era_snapshots = set(self.commits)

    def convert_for_icechunk_3(self, gc_flag: int, expiration_flag: int) -> None:
        """An upgrade to spec version 3 that converted the snapshots. The first one
        saves the two flags in the metadata, then disables them."""
        if not self.upgrade_converted:
            self.ops_log += [
                MetadataChangedUpdateModel(),
                FeatureFlagChangedUpdateModel(gc_flag, False),
                FeatureFlagChangedUpdateModel(expiration_flag, False),
            ]
        self.upgrade_converted = True

    def switch_to_icechunk_3(self, parents: dict[str, str | None]) -> None:
        """The switch. Every snapshot of the repo info has a spec version 3 object
        with the same id and parent; flags and metadata are as before the upgrade."""
        self.upgrade_converted = False
        self.ops_log.append(RepoMigratedUpdateModel(2, 3))
        self.spec_version = 3
        for snap_id, parent_id in parents.items():
            self.commits[snap_id].parent_id = parent_id
        # Icechunk 2 snapshot files no repo info entry lists get no spec version 3
        # object, and spec version 3 GC never deletes Icechunk 2 snapshot files.
        self.ondisk_snaps = dict(self.commits)
        # spec version 3 has no transaction logs
        self.pruned_ancestor_tx_logs = {}
        self.icechunk_2_files = True

    @property
    def has_commits(self) -> bool:
        return bool(self.commits)

    @property
    def commit_times(self) -> list[datetime.datetime]:
        """Return sorted list of all commit times."""
        return sorted(c.written_at for c in self.commits.values())

    def _commit(self, snap: SnapshotInfo) -> None:
        ref = snap.id
        self.commits[ref] = CommitModel.from_snapshot_and_store(
            snap, copy.deepcopy(self.store)
        )
        self.ondisk_snaps[ref] = self.commits[ref]
        self.changes_made = False
        self.HEAD = ref

        assert self.branch is not None
        self.branch_heads[self.branch] = ref

    def commit(self, snap: SnapshotInfo) -> None:
        assert self.branch is not None
        self._commit(snap)
        self.ops_log.append(NewCommitUpdateModel(self.branch, snap.id))

    def amend(self, snap: SnapshotInfo) -> None:
        """Amend the HEAD commit."""
        # this is simple because we aren't modeling the branch as a list of commits
        assert self.branch is not None
        prev_snap_id = self.branch_heads[self.branch]
        self._commit(snap)
        # Amend replaces the previous tip, so the new snapshot inherits its
        # pruned_ancestor_tx_logs
        if prev_snap_id in self.pruned_ancestor_tx_logs:
            self.pruned_ancestor_tx_logs[snap.id] = list(
                self.pruned_ancestor_tx_logs[prev_snap_id]
            )
        self.ops_log.append(CommitAmendedUpdateModel(self.branch, prev_snap_id, snap.id))

    def squash(self, onto: str, snap: SnapshotInfo) -> None:
        """Replace the commits of the branch after `onto` with `snap`."""
        assert self.branch is not None
        prev_snap_id = self.branch_heads[self.branch]
        self._commit(snap)
        self.commits[snap.id].parent_id = onto
        self.ops_log.append(
            CommitsSquashedUpdateModel(self.branch, prev_snap_id, snap.id, onto)
        )

    def set_metadata(self, meta: dict[str, Any]) -> None:
        self.metadata = meta
        self.ops_log.append(MetadataChangedUpdateModel())

    def checkout_commit(self, ref: str) -> None:
        assert str(ref) in self.commits
        # deepcopy so that we allow changes, but the committed store remains unchanged
        # TODO: consider Frozen stores in self.commit?
        self.store = copy.deepcopy(self.commits[ref].store)
        self.changes_made = False
        self.HEAD = ref
        self.branch = None

    def create_branch(self, name: str, commit: str) -> None:
        assert commit in self.commits
        self.branch_heads[name] = commit
        self.ops_log.append(BranchCreatedUpdateModel(name))

    def checkout_branch(self, ref: str) -> None:
        self.checkout_commit(self.branch_heads[ref])
        self.branch = ref

    # TODO: add `from_snapshot_id` to this
    def reset_branch(self, branch: str, commit: str) -> None:
        assert commit in self.commits
        prev_snap_id = self.branch_heads[branch]
        self.branch_heads[branch] = commit
        self.ops_log.append(BranchResetUpdateModel(branch, prev_snap_id))

    def delete_branch(self, branch_name: str) -> None:
        self.ops_log.append(
            BranchDeletedUpdateModel(branch_name, self.branch_heads[branch_name])
        )
        self._delete_branch(branch_name)

    def _delete_branch(self, branch_name: str) -> None:
        del self.branch_heads[branch_name]

    def delete_tag(self, tag: str) -> None:
        self.ops_log.append(TagDeletedUpdateModel(tag, self.tags[tag].commit_id))
        self._delete_tag(tag)

    def _delete_tag(self, tag: str) -> None:
        self.deleted_tags.add(tag)
        del self.tags[tag]

    def create_tag(self, tag_name: str, commit_id: str) -> None:
        assert commit_id in self.commits
        self.tags[tag_name] = TagModel(commit_id=str(commit_id))
        self.created_tags.add(tag_name)
        self.ops_log.append(TagCreatedUpdateModel(tag_name))

    def checkout_tag(self, ref: str) -> None:
        self.checkout_commit(self.tags[str(ref)].commit_id)

    def list_prefix(self, prefix: str) -> tuple[str, ...]:
        assert prefix == ""
        return tuple(self.store)

    def refs_iter(self) -> Iterator[str]:
        tag_iter = map(operator.attrgetter("commit_id"), self.tags.values())
        return itertools.chain(self.branch_heads.values(), tag_iter)

    def expire_snapshots(
        self,
        expired_snaps: set[str],
        *,
        older_than: datetime.datetime,
        delete_expired_branches: bool,
        delete_expired_tags: bool,
    ) -> ExpireInfo:
        if self.spec_version >= 3:
            return self.expire_snapshots_v3(
                expired_snaps,
                older_than=older_than,
                delete_expired_branches=delete_expired_branches,
                delete_expired_tags=delete_expired_tags,
            )
        # modeling expiration like icechunk does is complicated because of re-parenting logic.
        # Instead we assume that icechunk expired the right commits, and then we check that
        # the repo invariants hold.
        branch_pointees = set(self.branch_heads.values())
        tag_pointees = set(map(operator.attrgetter("commit_id"), self.tags.values()))
        for snapid in expired_snaps:
            snap = self.commits[snapid]
            assert snap.written_at < older_than
            assert snap.parent_id is not None
            # V1's released_snapshots can include ref tips that are merely
            # rewritten (not deleted), so we skip these checks for V1.
            if self.spec_version >= 2:
                if not delete_expired_tags:
                    assert snap.id not in tag_pointees
                if not delete_expired_branches:
                    assert snap.id not in branch_pointees

        # Ref deletion (tags/branches) is based on `expired_snapshot_ids`, NOT
        # `expired_snaps` (= released_snapshots in Rust).
        #  - released_snapshots: snapshots actually removed from the repo. Excludes
        #       root snapshots and snapshots protected by preserved refs (e.g. main).
        #  - expired_snapshot_ids: all non-root snapshots old enough to expire,
        #       regardless of ref protection. Used only for deciding which
        #       tag/branch *references* to delete. The snapshots are still preserved.
        # This means a feature branch sharing main's tip can deleted even though
        # the snapshot is preserved by main (#1520).
        #
        # In V2, root snapshots (no parent) are excluded so refs pointing
        # to the initial commit are never deleted.
        # V1 does not exclude root snapshots, so refs pointing to the initial commit
        # can be deleted.
        if self.spec_version >= 2:
            expired_snapshot_ids = {
                snap_id
                for snap_id, snap in self.commits.items()
                if snap.written_at < older_than and snap.parent_id is not None
            }
        else:
            # V1 checks only flushed_at (not parent_id) when deciding ref
            # deletion, so root-pointing refs can be deleted (#1534).
            expired_snapshot_ids = {
                snap_id
                for snap_id, snap in self.commits.items()
                if snap.written_at < older_than
            }

        # V1's released_snapshots can include branch/tag tips that are merely
        # rewritten (parent pointer changed), not truly removed. Don't remove
        # those from commits — they're still valid snapshots pointed to by refs.
        # V2's released_snapshots only contains snapshots truly removed from
        # the repo info, so all can be popped.
        ref_pointees = set(self.refs_iter()) if self.spec_version < 2 else set()

        # V1 expiration rewrites one snapshot file per ref, so a snapshot no ref
        # reaches keeps its parent: a later reset_branch to it makes that expired
        # ancestor reachable again. V2 rewrites every snapshot in the repo info.
        rewritable = (
            self.reachable_snapshots() if self.spec_version < 2 else set(self.commits)
        )

        for id in expired_snaps:
            # notice we don't delete from self.ondisk_snaps, those can still be deleted by GC
            # however we do pop from `commits` since that is a list of unexpired snaps
            if id not in ref_pointees:
                self.commits.pop(id, None)

        # A retained snapshot whose parent was released is
        # re-parented to the root, dropping every ancestor between it and the
        # root from its path; their tx logs (oldest first) are spliced into its
        # pruned_ancestor_tx_logs.
        # Must run before the re-parenting below rewrites the parents we walk here.
        if self.spec_version >= 2:
            for cid, c in self.commits.items():
                if c.parent_id not in expired_snaps:
                    continue
                collapsed: list[str] = []
                anc: str | None = c.parent_id
                while anc is not None and anc != self.initial_snapshot_id:
                    collapsed.append(anc)
                    ancestor = self.ondisk_snaps.get(anc)
                    anc = ancestor.parent_id if ancestor is not None else None
                harvested: list[str] = []
                for x in reversed(collapsed):
                    harvested.extend(self.pruned_ancestor_tx_logs.get(x, []))
                    harvested.append(x)
                self.pruned_ancestor_tx_logs[cid] = harvested

            # A released snapshot leaves the repo info. Only the repo info
            # stores pruned_ancestor_tx_logs, so the release destroys the
            # released snapshot's refs.
            for id in expired_snaps:
                self.pruned_ancestor_tx_logs.pop(id, None)

        # we reparent to the initial snapshot for simplicity. This should be good enough to make
        # self.reachable_snapshots() accurate.
        for cid, c in self.commits.items():
            if cid in rewritable and c.parent_id in expired_snaps:
                c.parent_id = self.initial_snapshot_id

        if delete_expired_tags:
            tags_to_delete = {
                k for k, v in self.tags.items() if v.commit_id in expired_snapshot_ids
            }
            note(f"deleting tags {tags_to_delete=!r}")
            for tag in tags_to_delete:
                self._delete_tag(tag)
        else:
            tags_to_delete = set()

        if delete_expired_branches:
            branches_to_delete = {
                k
                for k, v in self.branch_heads.items()
                if k != DEFAULT_BRANCH and v in expired_snapshot_ids
            }
            note(f"deleting branches {branches_to_delete=!r}")
            for branch in branches_to_delete:
                self._delete_branch(branch)
        else:
            branches_to_delete = set()

        self.ops_log.append(ExpirationRanUpdateModel())
        return ExpireInfo(
            expired_snapshots=expired_snaps,
            deleted_branches=branches_to_delete,
            deleted_tags=tags_to_delete,
        )

    def ancestor_chain(self, snap_id: str) -> list[str]:
        """`snap_id` and its ancestors in `commits`, nearest first."""
        chain = []
        current: str | None = snap_id
        while current is not None:
            chain.append(current)
            current = self.commits[current].parent_id
        return chain

    def expire_snapshots_v3(
        self,
        released: set[str],
        *,
        older_than: datetime.datetime,
        delete_expired_branches: bool,
        delete_expired_tags: bool,
    ) -> ExpireInfo:
        """Spec version 3: computes what expiration keeps, by brute force, checks
        that the repository released exactly the rest, and applies it."""
        expired = {
            snap_id
            for snap_id, snap in self.commits.items()
            if snap.written_at < older_than and snap.parent_id is not None
        }
        seeds = set(self.commits) - expired
        seeds.add(self.branch_heads[DEFAULT_BRANCH])
        if not delete_expired_branches:
            seeds.update(self.branch_heads.values())
        if not delete_expired_tags:
            seeds.update(tag.commit_id for tag in self.tags.values())

        chains = {snap_id: self.ancestor_chain(snap_id) for snap_id in self.commits}
        ancestors = {snap_id: set(chain) for snap_id, chain in chains.items()}

        def merge_base(a: str, b: str) -> str:
            # every chain ends at the first snapshot, so there is always one
            return next(x for x in chains[a] if x in ancestors[b])

        kept = set(seeds)
        while True:
            bases = {merge_base(a, b) for a, b in itertools.combinations(kept, 2)}
            if bases <= kept:
                break
            kept |= bases

        expected = set(self.commits) - kept
        assert released == expected, (
            f"released mismatch: only repo={released - expected}, "
            f"only model={expected - released}"
        )

        # computed on the old parents, applied after
        new_parents = {
            snap_id: next((x for x in chains[snap_id][1:] if x in kept), None)
            for snap_id in kept
        }
        for snap_id, parent_id in new_parents.items():
            self.commits[snap_id].parent_id = parent_id
        # released snapshots stay in `ondisk_snaps` until GC deletes them
        for snap_id in released:
            del self.commits[snap_id]

        tags_to_delete = (
            {k for k, v in self.tags.items() if v.commit_id in expired}
            if delete_expired_tags
            else set()
        )
        branches_to_delete = (
            {
                k
                for k, v in self.branch_heads.items()
                if k != DEFAULT_BRANCH and v in expired
            }
            if delete_expired_branches
            else set()
        )
        note(f"deleting tags {tags_to_delete=!r}")
        note(f"deleting branches {branches_to_delete=!r}")
        for tag in tags_to_delete:
            self._delete_tag(tag)
        for branch in branches_to_delete:
            self._delete_branch(branch)

        self.ops_log.append(ExpirationRanUpdateModel())
        return ExpireInfo(
            expired_snapshots=released,
            deleted_branches=branches_to_delete,
            deleted_tags=tags_to_delete,
        )

    def garbage_collect_v3(
        self,
        older_than: datetime.datetime,
        created_at_by_id: dict[str, datetime.datetime],
    ) -> set[str]:
        """Spec version 3: the snapshot objects GC deletes. GC removes the entries
        nothing live reaches and never re-parents."""

        def old(snap_id: str) -> bool:
            # an object the listing lacks can't be deleted by this run
            created_at = created_at_by_id.get(snap_id)
            if created_at is None:
                return False
            if created_at.microsecond == 0:
                return created_at + datetime.timedelta(seconds=1) <= older_than
            return created_at < older_than

        def reached(roots: set[str]) -> set[str]:
            out: set[str] = set()
            for root in roots:
                current: str | None = root
                while current is not None and current not in out:
                    out.add(current)
                    current = self.commits[current].parent_id
            return out

        by_refs = reached(set(self.refs_iter()))
        too_new = {
            snap_id
            for snap_id in self.commits
            if snap_id not in by_refs and not old(snap_id)
        }
        live = by_refs | reached(too_new)

        deleted = {
            snap_id
            for snap_id in self.ondisk_snaps
            if snap_id not in live and old(snap_id)
        }
        # every entry that is not live is old, so its object goes with it
        assert set(self.commits) - live <= deleted
        for snap_id in deleted:
            self.commits.pop(snap_id, None)
            del self.ondisk_snaps[snap_id]

        note(f"Deleted snapshots in model: {deleted!r}")
        self.ops_log.append(GCRanUpdateModel())
        return deleted

    def reachable_snapshots(self) -> set[str]:
        assert self.initial_snapshot_id is not None
        # V1 walks parent pointers in the snapshot files, so a snapshot dropped
        # from `commits` by expiration is still reachable while its file lives.
        # V2 walks the repo info ancestry, which only holds `commits`.
        snaps = self.ondisk_snaps if self.spec_version < 2 else self.commits
        reachable_snaps: set[str] = set((self.initial_snapshot_id,))
        for ref_id in self.refs_iter():
            commit_id: str | None = ref_id
            while commit_id is not None and commit_id in snaps:
                reachable_snaps.add(commit_id)
                commit_id = snaps[commit_id].parent_id
        return reachable_snaps

    def garbage_collect(
        self,
        older_than: datetime.datetime,
        created_at_by_id: dict[str, datetime.datetime],
    ) -> set[str]:
        """Predict which snapshots Rust GC will delete.

        Uses storage-level created_at (not written_at/flushed_at) to match
        Rust's gc_snapshots. The store can floor a created_at to a whole
        second. Rust then deletes it only after that whole second passes.
        The created_at_by_id dict must be captured *before* calling Rust
        GC, since GC deletes the files from storage.
        """
        if self.spec_version >= 3:
            return self.garbage_collect_v3(older_than, created_at_by_id)
        reachable_snaps = self.reachable_snapshots()

        def created_entirely_before(created_at: datetime.datetime) -> bool:
            if created_at.microsecond == 0:
                return created_at + datetime.timedelta(seconds=1) <= older_than
            return created_at < older_than

        deleted = {
            k
            for k in set(self.ondisk_snaps) - reachable_snaps
            if created_entirely_before(created_at_by_id[k])
        }

        new_parents: dict[str, str | None] = {}
        if self.spec_version >= 2:
            # GC re-parents a kept snapshot whose parent run was deleted to its
            # nearest surviving ancestor, harvesting the deleted ancestors' tx
            # logs (oldest first) into pruned_ancestor_tx_logs.
            # Unlike expiration this collapses only the consecutive deleted run,
            # leaving surviving ancestors on the path.
            for cid, c in self.commits.items():
                if cid in deleted or c.parent_id not in deleted:
                    continue
                collapsed: list[str] = []
                anc: str | None = c.parent_id
                while anc is not None and anc in deleted:
                    collapsed.append(anc)
                    ancestor = self.ondisk_snaps.get(anc)
                    anc = ancestor.parent_id if ancestor is not None else None
                harvested: list[str] = []
                for x in reversed(collapsed):
                    harvested.extend(self.pruned_ancestor_tx_logs.get(x, []))
                    harvested.append(x)
                self.pruned_ancestor_tx_logs[cid] = harvested
                new_parents[cid] = anc

        for k in deleted:
            self.commits.pop(k, None)
            self.ondisk_snaps.pop(k, None)
            self.pruned_ancestor_tx_logs.pop(k, None)

        if self.spec_version >= 2:
            # V2's delete_snapshots_from_repo_info re-parents a kept snapshot
            # whose parent was GC'd to its nearest surviving ancestor (the
            # harvest walk's endpoint), falling back to the initial snapshot
            # when the whole chain was deleted.
            for cid, anc in new_parents.items():
                self.commits[cid].parent_id = (
                    anc if anc is not None else self.initial_snapshot_id
                )
        else:
            # V1 doesn't rewrite parent pointers, so commits whose parents
            # were GC'd have broken ancestry and are effectively unusable.
            # Remove them from commits so we don't try to use them
            while orphaned := {
                k
                for k, c in self.commits.items()
                if c.parent_id is not None
                and (c.parent_id in deleted or c.parent_id not in self.ondisk_snaps)
            }:
                for k in orphaned:
                    self.commits.pop(k, None)

        note(f"Deleted snapshots in model: {deleted!r}")
        self.ops_log.append(GCRanUpdateModel())
        return deleted

    def sync_from_repo(self, repo: Any, storage: Any) -> None:
        """Sync model state from an actual repo after expire/GC.

        The repo is the source of truth. We retain only branches, tags,
        and commits that still exist in the repo / on disk.
        """
        # Retain only branches/tags that still exist
        repo_branches = set(repo.list_branches())
        self.branch_heads = {
            k: v for k, v in self.branch_heads.items() if k in repo_branches
        }
        repo_tags = set(repo.list_tags())
        self.tags = {k: v for k, v in self.tags.items() if k in repo_tags}

        # Drop commits/ondisk_snaps whose snapshot files are gone
        on_disk = {
            obj.key.removeprefix("snapshots/")
            for obj in storage.list_objects_metadata(prefix="snapshots")
        }
        self.commits = {k: v for k, v in self.commits.items() if k in on_disk}
        self.ondisk_snaps = {k: v for k, v in self.ondisk_snaps.items() if k in on_disk}
        self.pruned_ancestor_tx_logs = {
            k: v for k, v in self.pruned_ancestor_tx_logs.items() if k in self.commits
        }

        # Reparent commits whose parent was deleted
        for c in self.commits.values():
            if c.parent_id is not None and c.parent_id not in on_disk:
                c.parent_id = self.initial_snapshot_id

        # Fix up HEAD / branch if current checkout was invalidated
        branch = (
            self.branch
            if self.branch and self.branch in self.branch_heads
            else DEFAULT_BRANCH
        )
        self.checkout_branch(branch)


class VersionControlStateMachine(RuleBasedStateMachine):
    """
    We use bundles to track the state, since Hypothesis will then
    preferably draw the same value for different rules.
    e.g. create branch 'X', then delete branch 'X'
    """

    commits = Bundle("commits")
    tags = Bundle("tags")
    branches = Bundle("branches")

    def __init__(self, actor: Any = None, ic_module: Any = None) -> None:
        super().__init__()

        note("----------")
        self.model = Model()
        self.storage: Storage | None = None
        self.actor = actor or Repository
        self.ic = ic_module or icechunk

    def _initialize_model_and_data(self, data: st.DataObject) -> None:
        """Set up model state and initial data after repo is created/opened."""
        self.session = self.repo.writable_session(DEFAULT_BRANCH)

        snap = next(iter(self.repo.ancestry(branch=DEFAULT_BRANCH)))
        self.initial_snapshot = snap

        self.model.initialize(snap=snap)

        # initialize with some data always
        # TODO: always setting array metadata, since we cannot overwrite an existing group's zarr.json
        #       with an array's zarr.json
        # TODO: consider adding a deeper understanding of the zarr model rather than just setting docs?
        self.set_doc(path="zarr.json", value=data.draw(v3_array_metadata))

    def _make_storage(self) -> Storage:
        return self.ic.in_memory_storage()  # type: ignore[no-any-return]

    @initialize(
        data=st.data(),
        target=branches,
        # spec version 3 in half of the examples
        spec_version=st.sampled_from([1, 2, 3, 3]),
        # Both latencies are zero (~75%) or both non-zero (~25%)
        # to exercise the flushed_at vs created_at timing gap in GC.
        latency=st.one_of(
            st.just((0, 0)),
            st.just((0, 0)),
            st.just((0, 0)),
            st.tuples(st.integers(5, 10), st.just(0)),
        ),
    )
    def initialize(
        self,
        data: st.DataObject,
        spec_version: Literal[1, 2, 3],
        latency: tuple[int, int] = (0, 0),
    ) -> str:
        write_latency_ms, read_latency_ms = latency
        inner = self._make_storage()
        if write_latency_ms or read_latency_ms:
            self.storage = LatencyStorage(
                inner,
                write_latency_ms=write_latency_ms,
                read_latency_ms=read_latency_ms,
            )
        else:
            self.storage = inner
        config = data.draw(repository_configs(ic_module=self.ic))
        self.model.initial_spec_version = spec_version
        self.model.spec_version = spec_version

        # spec_version=1 rejects rectilinear chunk grids. The package conftest
        # globally enables `array.rectilinear_chunks`; turn it off for v1
        # examples so v3_array_metadata doesn't draw rectilinear grids.
        if "array.rectilinear_chunks" in zarr.config:
            zarr.config.set({"array.rectilinear_chunks": spec_version != 1})

        if Version(self.ic.__version__).major >= 2:
            self.repo = self.actor.create(
                self.storage,
                spec_version=spec_version,
                config=config,
            )
        else:
            self.repo = self.actor.create(
                self.storage,
                config=config,
            )

        self._initialize_model_and_data(data)
        return DEFAULT_BRANCH

    def new_store(self) -> None:
        self.session = self.repo.writable_session(DEFAULT_BRANCH)

    @property
    def sync_store(self) -> NewSyncStoreWrapper:
        return NewSyncStoreWrapper(self.session.store)

    @precondition(lambda self: self.model.branch is not None)
    @rule(data=st.data(), ncommits=st.integers(3, 10), target=commits)
    def set_and_commit(self, data: st.DataObject, ncommits: int) -> Any:
        amend_or_commit = data.draw(
            st.lists(st.booleans(), min_size=ncommits, max_size=ncommits)
        )
        # We have so many rules now it is hard to build up long history
        # instead we explicitly add a rule to make a lot of commits
        commit_ids = []
        for should_amend in amend_or_commit:
            # We need to ensure we overwrite with different data, otherwise icechunk doesn't register a change.
            # Delete first then set, to avoid slow hypothesis filter rejection.
            path, meta = data.draw(st.tuples(metadata_paths, v3_array_metadata))
            self.delete_doc(path)
            self.set_doc(path, meta)
            msg = data.draw(st.text(max_size=MAX_TEXT_SIZE))
            if (
                should_amend
                and len(self.model.commits) > 1
                and self.model.spec_version >= 2
            ):
                self.amend(msg)
            else:
                commit_ids.append(self.commit(msg))
        return multiple(*commit_ids)

    @rule(path=metadata_paths, value=v3_array_metadata)
    def set_doc(self, path: str, value: Buffer) -> None:
        note(f"setting path {path!r} with {value.to_bytes()!r}")
        if self.model.branch is not None:
            self.sync_store.set(path, value)
            self.model[path] = value
        else:
            # not at branch head, modifications not possible.
            with pytest.raises(IcechunkError, match="read-only store"):
                self.sync_store.set(path, value)

    def delete_doc(self, path: str) -> None:
        note(f"deleting path {path!r}")
        if self.model.branch is not None:
            self.sync_store.delete(path)
            self.model.delete_doc(path)

    @precondition(lambda self: self.model.spec_version >= 2)
    # replacing the metadata would drop the flag values a converting upgrade keeps there
    @precondition(lambda self: not self.model.upgrade_converted)
    @rule(meta=simple_attrs)
    def set_metadata(self, meta: dict[str, Any]) -> None:
        note(f"setting metadata {meta!r}")
        self.repo.set_metadata(meta)
        self.model.set_metadata(meta)

    @rule(dry_run=st.booleans(), delete_unused_v1_files=st.booleans())
    @precondition(lambda self: self.model.spec_version == 1)
    def upgrade_spec_version(self, dry_run: bool, delete_unused_v1_files: bool) -> None:
        # don't test simple cases of catching error upgradging a v2 spec
        # that should be covered in unit tests
        self.repo = icechunk.upgrade_icechunk_repository(
            self.repo, dry_run=dry_run, delete_unused_v1_files=delete_unused_v1_files
        )
        # Reopening discards uncommitted changes - reset session and model
        branch = (
            self.model.branch
            if self.model.branch in self.model.branch_heads
            else DEFAULT_BRANCH
        )
        self.session = self.repo.writable_session(branch)
        self.model.checkout_branch(branch)

        self.model.upgrade(dry_run)
        if not dry_run:
            assert self.repo.spec_version == 2

    @rule(
        dry_run=st.booleans(),
        switch=st.booleans(),
        check=st.sampled_from(["tips", "all", "none"]),
    )
    @precondition(lambda self: self.model.spec_version == 2)
    def upgrade_to_spec_version_3(
        self, dry_run: bool, switch: bool, check: Literal["tips", "all", "none"]
    ) -> None:
        note(f"upgrading to spec version 3 {dry_run=!r} {switch=!r} {check=!r}")
        flag_ids = {flag.name: flag.id for flag in self.repo.feature_flags()}
        parents = {
            snap_id: self.repo.lookup_snapshot(snap_id).parent_id
            for snap_id in self.model.commits
        }
        ops_before = [(op.kind, op.updated_at) for op in self.repo.ops_log()]
        was_converted = self.model.upgrade_converted

        self.repo = icechunk.upgrade_icechunk_repository(
            self.repo, dry_run=dry_run, switch=switch, check=check
        )
        # uncommitted changes went with the old repository object
        branch = (
            self.model.branch
            if self.model.branch in self.model.branch_heads
            else DEFAULT_BRANCH
        )
        self.session = self.repo.writable_session(branch)
        self.model.checkout_branch(branch)

        if dry_run:
            assert self.repo.spec_version == 2
            assert [(op.kind, op.updated_at) for op in self.repo.ops_log()] == ops_before
            return
        self.model.convert_for_icechunk_3(
            flag_ids["garbage_collection"], flag_ids["expiration"]
        )
        if not switch:
            assert self.repo.spec_version == 2
            disabled = {flag.name for flag in self.repo.disabled_feature_flags()}
            assert {"garbage_collection", "expiration"} <= disabled
            return

        assert self.repo.spec_version == 3
        assert {
            snap_id: self.repo.lookup_snapshot(snap_id).parent_id for snap_id in parents
        } == parents
        # the whole Icechunk 2 ops log, under what the upgrade added
        ops_after = [(op.kind, op.updated_at) for op in self.repo.ops_log()]
        added = 1 if was_converted else 4
        assert len(ops_after) == len(ops_before) + added
        assert ops_after[added:] == ops_before
        self.model.switch_to_icechunk_3(parents)

    @rule(dry_run=st.booleans())
    @precondition(lambda self: self.model.icechunk_2_files)
    def delete_icechunk_2_files(self, dry_run: bool) -> None:
        assert self.storage is not None
        before = {obj.key for obj in self.storage.list_objects_metadata()}
        icechunk_2 = {
            key
            for key in before
            if key.startswith(("manifests/", "transactions/", "overwritten/", "refs/"))
            or key == "config.yaml"
            or (key.startswith("snapshots/") and key.count("/") == 1)
        }
        note(f"deleting {len(icechunk_2)} Icechunk 2 files {dry_run=!r}")

        report = icechunk.delete_icechunk_2_files(self.repo, dry_run=dry_run)

        after = {obj.key for obj in self.storage.list_objects_metadata()}
        assert report.failed == 0
        assert report.objects == len(icechunk_2)
        if dry_run:
            assert after == before
        else:
            assert after == before - icechunk_2
            self.model.icechunk_2_files = False

    @rule(data=st.data())
    def reopen_repository(self, data: st.DataObject) -> None:
        config = data.draw(repository_configs(ic_module=self.ic))
        self._reopen_repository(config)

    def _reopen_repository(self, config: RepositoryConfig | None = None) -> None:
        """Reopen the repository from storage to get fresh state.

        This discards any uncommitted changes.
        """
        assert self.storage is not None, "storage must be initialized"
        self.repo = self.actor.open(self.storage, config=config)
        note(f"Reopened repository (spec_version={self.model.spec_version})")

        # Reopening discards uncommitted changes - reset model to last committed state
        branch = (
            self.model.branch
            if self.model.branch in self.model.branch_heads
            else DEFAULT_BRANCH
        )
        self.session = self.repo.writable_session(branch)
        self.model.checkout_branch(branch)

    @rule(message=st.text(max_size=MAX_TEXT_SIZE), target=commits)
    @precondition(lambda self: self.model.changes_made)
    def commit(self, message: str) -> str:
        branch = self.session.branch
        assert branch is not None
        commit_id = self.session.commit(message)
        snapinfo = next(iter(self.repo.ancestry(branch=branch)))
        assert snapinfo.id == commit_id
        self.session = self.repo.writable_session(branch)
        note(f"Created commit: {snapinfo!r}")
        self.model.commit(snapinfo)
        return commit_id

    @rule(message=st.text(max_size=MAX_TEXT_SIZE), target=commits)
    # TODO: update changes made rule depending on result of
    # https://github.com/earth-mover/icechunk/issues/1532
    @precondition(
        lambda self: (
            (self.model.changes_made)
            and (self.model.spec_version >= 2)
            and len(self.model.commits) > 1
        )
    )
    def amend(self, message: str) -> str:
        branch = self.session.branch
        assert branch is not None
        old_head = next(iter(self.repo.ancestry(branch=branch)))
        note(f"Amending commit on branch {branch!r} with id {old_head!r}")
        # After expiration, HEAD can be reparented to parent_id=None even
        # though the model thinks it has a parent. Amending a root panics
        # in Rust (unreachable!), so skip when the repo state disagrees.
        assume(old_head.parent_id is not None)

        commit_id = self.session.amend(message)
        snapinfo = next(iter(self.repo.ancestry(branch=branch)))
        assert snapinfo.id == commit_id
        self.session = self.repo.writable_session(branch)

        # Update model
        self.model.amend(snapinfo)
        return commit_id

    @rule(data=st.data(), message=st.text(max_size=MAX_TEXT_SIZE), target=commits)
    @precondition(
        lambda self: (
            self.model.spec_version >= 3
            and not self.model.changes_made
            and self.model.branch is not None
            and len(self.model.ancestor_chain(self.model.branch_heads[self.model.branch]))
            > 1
        )
    )
    def squash(self, data: st.DataObject, message: str) -> str:
        branch = self.session.branch
        assert branch is not None
        tip = self.model.branch_heads[branch]
        onto = data.draw(st.sampled_from(self.model.ancestor_chain(tip)[1:]))
        note(f"Squashing branch {branch!r} onto {onto!r}")

        commit_id = self.repo.squash(branch, onto, message=message)
        snapinfo = next(iter(self.repo.ancestry(branch=branch)))
        assert snapinfo.id == commit_id
        assert snapinfo.parent_id == onto
        self.session = self.repo.writable_session(branch)

        self.model.squash(onto, snapinfo)
        return commit_id

    @rule(ref=commits)
    def checkout_commit(self, ref: str) -> None:
        if ref not in self.model.commits:
            # V1 expired snapshots stay on disk so checkout succeeds, but
            # the model no longer tracks their store contents.
            assume(self.model.spec_version >= 2)
            note(f"Checking out commit {ref}, expecting error")
            with pytest.raises(IcechunkError):
                self.repo.readonly_session(snapshot_id=ref)
        else:
            note(f"Checking out commit {ref}")
            self.session = self.repo.readonly_session(snapshot_id=ref)
            assert self.session.read_only
            self.model.checkout_commit(ref)
            self.check_commit(ref)

    @rule(ref=tags)
    def checkout_tag(self, ref: str) -> None:
        """
        Tags and branches are combined here since checkout magically works for both.
        This test is relying on the model tracking tags and branches accurately.
        """
        maybe_tag = self.model.tags.get(ref)
        if maybe_tag and maybe_tag.commit_id in self.model.commits:
            note(f"Checking out tag {ref!r}")
            self.session = self.repo.readonly_session(tag=ref)
            assert self.session.read_only
            self.model.checkout_tag(ref)
        else:
            note("Expecting error.")
            with pytest.raises(IcechunkError):
                self.repo.readonly_session(tag=ref)

    @rule(ref=branches)
    def checkout_branch(self, ref: str) -> None:
        # TODO: sometimes readonly?
        branch_head = self.model.branch_heads.get(ref)
        if branch_head is not None and branch_head in self.model.commits:
            note(f"Checking out branch {ref!r}")
            self.session = self.repo.writable_session(ref)
            assert not self.session.read_only
            self.model.checkout_branch(ref)
        else:
            with pytest.raises(IcechunkError):
                note(f"Expecting error when checking out branch {ref!r}")
                self.repo.writable_session(ref)

    def _v1_chain_fully_modelled(self, commit: str) -> bool:
        """True when a commit's full on-disk ancestry is still in the model.

        V1 expiration rewrites only ref-reachable chains, so an unreachable
        commit's on-disk ancestry can still pass through expired snapshots the
        model dropped — or, after GC deletes their files, become unreadable
        entirely. Refs must not be created or reset onto such chains.
        """
        try:
            chain = {s.id for s in self.repo.ancestry(snapshot_id=commit)}
        except IcechunkError:
            return False
        return chain <= set(self.model.commits)

    @rule(name=ref_name_text, commit=commits, target=branches)
    def create_branch(self, name: str, commit: str) -> str:
        note(f"Creating branch {name!r} for commit {commit!r}")

        # V1 expired snapshots stay on disk so create_branch succeeds, but
        # the model no longer tracks their store contents.
        if self.model.spec_version == 1:
            assume(commit in self.model.commits)
            assume(self._v1_chain_fully_modelled(commit))

        # we can create a tag and branch with the same name
        if name not in self.model.branch_heads and commit in self.model.commits:
            self.repo.create_branch(name, commit)
            self.model.create_branch(name, commit)
        else:
            note("Expecting error.")
            with pytest.raises(IcechunkError):
                self.repo.create_branch(name, commit)
        # returning this `name` to the Bundle is OK even if the branch was not created
        # This will test out checking out and deleting a branch that does not exist.
        return name

    @precondition(lambda self: self.model.has_commits)
    @rule(name=ref_name_text, commit_id=commits, target=tags)
    def create_tag(self, name: str, commit_id: str) -> str:
        note(f"Creating tag {name!r} for commit {commit_id!r}")
        # V1 expired snapshots stay on disk so create_tag succeeds, but
        # the model no longer tracks their store contents.
        if self.model.spec_version == 1:
            assume(commit_id in self.model.commits)
            assume(self._v1_chain_fully_modelled(commit_id))
        if (
            name in self.model.created_tags
            or name in self.model.tags
            or commit_id not in self.model.commits
        ):
            note("Expecting error.")
            with pytest.raises(IcechunkError):
                self.repo.create_tag(name, commit_id)
        else:
            self.repo.create_tag(name, commit_id)
            self.model.create_tag(name, commit_id)
        # returning this `name` to the Bundle is OK even if the tag was not created
        # This will test out checking out and deleting a tag that does not exist.
        return name

    @precondition(lambda self: self.model.changes_made)
    @rule()
    def discard_changes(self) -> None:
        note(f"Discarding changes (branch={self.model.branch})")
        self.session.discard_changes()
        if self.model.branch is not None:
            self.model.checkout_branch(self.model.branch)
        else:
            if self.session.snapshot_id in self.model.commits:
                self.model.checkout_commit(self.session.snapshot_id)
            else:
                # this can happen if we expire the snapshot of the current session
                self.session = self.repo.writable_session(DEFAULT_BRANCH)
                self.model.checkout_branch(DEFAULT_BRANCH)

    # if there are changes in a session tied to the same branch
    # then an attempt to commit from that session will raise a conflict
    # (as is expected)
    @precondition(lambda self: not self.model.changes_made)
    @rule(branch=branches, commit=commits)
    def reset_branch(self, branch: str, commit: str) -> None:
        # V1 expired snapshots stay on disk so reset_branch would succeed,
        # but modelling that divergence isn't worthwhile — just skip.
        if self.model.spec_version == 1:
            assume(commit in self.model.commits)
            assume(self._v1_chain_fully_modelled(commit))
        if branch not in self.model.branch_heads or commit not in self.model.commits:
            note(f"resetting branch {branch}, expecting error.")
            with pytest.raises(IcechunkError):
                self.repo.reset_branch(branch, commit)
        else:
            note(
                f"resetting branch {branch} from {self.model.branch_heads[branch]} to {commit}"
            )
            self.repo.reset_branch(branch, commit)
            self.model.reset_branch(branch, commit)
            self.maybe_checkout_branch(branch, checkout_branch=branch)

    def maybe_checkout_branch(
        self, modified_branch: str, *, checkout_branch: str = DEFAULT_BRANCH
    ) -> None:
        # TODO: if we delete the current branch, we hold on to an invalid session
        #       this is confusing UX. any attempts to commit will create a conflict
        if self.model.branch == modified_branch:
            self.session = self.repo.writable_session(checkout_branch)
            self.model.checkout_branch(checkout_branch)

    @rule(branch=consumes(branches))
    def delete_branch(self, branch: str) -> None:
        note(f"Deleting branch {branch!r}")
        if branch in self.model.branch_heads:
            if branch == DEFAULT_BRANCH:
                note("Expecting error.")
                with pytest.raises(
                    IcechunkError, match=f"{DEFAULT_BRANCH} branch cannot be deleted"
                ):
                    self.repo.delete_branch(branch)
            else:
                self.repo.delete_branch(branch)
                self.model.delete_branch(branch)
                self.maybe_checkout_branch(branch)

        else:
            note("Expecting error.")
            with pytest.raises(IcechunkError):
                self.repo.delete_branch(branch)

    @rule(tag=consumes(tags))
    def delete_tag(self, tag: str) -> None:
        note(f"Deleting tag {tag!r}")
        if tag not in self.model.tags:
            with pytest.raises(IcechunkError):
                self.repo.delete_tag(tag)
        else:
            self.repo.delete_tag(tag)
            self.model.delete_tag(tag)

    @precondition(lambda self: bool(self.model.commits))
    # disabled between an upgrade's conversion and its switch
    @precondition(lambda self: not self.model.upgrade_converted)
    @rule(
        data=st.data(),
        delete_expired_branches=st.sampled_from([True, True, True, False]),
        delete_expired_tags=st.sampled_from([True, True, True, False]),
    )
    def expire_snapshots(
        self,
        data: st.DataObject,
        delete_expired_branches: bool,
        delete_expired_tags: bool,
    ) -> None:
        assert self.storage is not None
        older_than = draw_older_than(data, self.storage, self.repo)
        note(
            f"Expiring snapshots {older_than=!r}, {delete_expired_branches=!r}, {delete_expired_tags=!r}"
        )

        # Track branches and tags before expiration
        branches_before = set(self.repo.list_branches())
        tags_before = set(self.repo.list_tags())

        actual = self.repo.expire_snapshots(
            older_than,
            delete_expired_branches=delete_expired_branches,
            delete_expired_tags=delete_expired_tags,
        )
        # note(f"repo  expired snaps={actual!r}")

        # We _never_ delete main's HEAD or the initial snapshot.
        # However, V1's released_snapshots has different semantics: it can include
        # branch tips that are merely rewritten (parent pointer changed),
        # not truly deleted. So only assert this for V2.
        if self.model.spec_version >= 2:
            assert self.model.branch_heads["main"] not in actual
        # we never expire the initial snapshot
        assert self.initial_snapshot.id not in actual
        # V2 reparents correctly so no retained snapshot has an expired parent.
        # V1's released_snapshots can include the tip itself (which is
        # rewritten, not deleted), so this invariant doesn't hold for V1.
        if self.model.spec_version >= 2:
            for snap in set(self.model.commits) - actual:
                actualsnap = self.repo.lookup_snapshot(snap)
                assert actualsnap.parent_id not in actual

        # Track branches and tags after expiration
        branches_after = set(self.repo.list_branches())
        tags_after = set(self.repo.list_tags())
        actual_deleted_branches = branches_before - branches_after
        actual_deleted_tags = tags_before - tags_after

        expected = self.model.expire_snapshots(
            actual,
            older_than=older_than,
            delete_expired_branches=delete_expired_branches,
            delete_expired_tags=delete_expired_tags,
        )
        if self.model.spec_version >= 3:
            # every kept snapshot is re-parented to its nearest kept ancestor
            for snap_id, commit in self.model.commits.items():
                assert self.repo.lookup_snapshot(snap_id).parent_id == commit.parent_id
        # note(f"from model: {expected}")
        # note(f"actual: {actual}")
        # note(f"{actual_deleted_branches=!r}, {actual_deleted_tags=!r}")

        event(f"commits expired: {len(actual)}")
        event(f"tags expired: {len(actual_deleted_tags)}")
        event(f"branches expired: {len(actual_deleted_branches)}")

        # Check that expired snapshots are actually removed from ancestry.
        # Not for V1: its released snapshots can include the rewritten tip.
        if self.model.spec_version >= 2:
            remaining_snapshot_ids: set[str] = set()
            for branch in branches_after:
                remaining_snapshot_ids.update(
                    snapshot.id for snapshot in self.repo.ancestry(branch=branch)
                )

            expired_but_remaining = actual & remaining_snapshot_ids
            assert not expired_but_remaining, (
                f"Snapshots marked as expired but still in ancestry: {expired_but_remaining}"
            )
        if self.model.spec_version >= 3:
            # released snapshots are gone from the repo info
            for snap_id in actual:
                with pytest.raises(IcechunkError, match=f"not found.*{snap_id}"):
                    self.repo.lookup_snapshot(snap_id)

        assert actual_deleted_branches == expected.deleted_branches, (
            f"deleted branches mismatch: actual={actual_deleted_branches}, expected={expected.deleted_branches}"
        )
        assert actual_deleted_tags == expected.deleted_tags, (
            f"deleted tags mismatch: actual={actual_deleted_tags}, expected={expected.deleted_tags}"
        )

        for branch in actual_deleted_branches:
            self.maybe_checkout_branch(branch)

    @precondition(lambda self: bool(self.model.commit_times))
    # disabled between an upgrade's conversion and its switch
    @precondition(lambda self: not self.model.upgrade_converted)
    @rule(data=st.data())
    def garbage_collect(self, data: st.DataObject) -> None:
        assert self.storage is not None
        older_than = draw_older_than(data, self.storage, self.repo)
        note(f"running garbage_collect for {older_than=!r}")

        def counted(key: str) -> bool:
            # spec version 3 objects fan out as `xx/yy/<id>` under the prefix; the
            # flat keys are Icechunk 2 files an upgrade keeps, with the same ids
            return self.model.spec_version < 3 or key.count("/") == 2

        # Capture snapshot created_at before Rust GC deletes files
        created_at_by_id = {
            obj.key.rsplit("/", 1)[-1]: obj.created_at
            for obj in self.storage.list_objects_metadata(prefix="snapshots")
            if counted(obj.key)
        }
        summary = self.repo.garbage_collect(older_than)
        note(f"actual GC result {summary=!r}")
        expected = self.model.garbage_collect(older_than, created_at_by_id)
        assert summary.snapshots_deleted == len(expected), (
            summary.snapshots_deleted,
            expected,
        )
        if self.model.spec_version >= 3:
            stored = {
                obj.key.rsplit("/", 1)[-1]
                for obj in self.storage.list_objects_metadata(prefix="snapshots")
                if counted(obj.key)
            }
            assert stored == set(self.model.ondisk_snaps), (
                f"only stored={stored - set(self.model.ondisk_snaps)}, "
                f"only model={set(self.model.ondisk_snaps) - stored}"
            )
            # GC never re-parents
            for snap_id, commit in self.model.commits.items():
                assert self.repo.lookup_snapshot(snap_id).parent_id == commit.parent_id
            for snap_id in expected:
                with pytest.raises(IcechunkError, match=f"not found.*{snap_id}"):
                    self.repo.lookup_snapshot(snap_id)

        event(f"snapshots garbage collected: {len(expected)}")

        # deleted a checked out snapshot :?
        for snapshot in expected:
            if self.model.HEAD == snapshot:
                note(f"deleted the checked out snapshot {snapshot}, creating new session")
                self.session = self.repo.writable_session(DEFAULT_BRANCH)
                self.model.checkout_branch(DEFAULT_BRANCH)

    def check_commit(self, commit: str) -> None:
        # utility function, not an invariant
        assume(commit in self.model.commits)
        expected = self.model.commits[commit]
        actual = self.repo.lookup_snapshot(commit)
        assert actual.id == expected.id
        # assert actual.parent_id == expected.parent_id
        # even after expiration, written_at is unmodified
        assert actual.written_at == expected.written_at

    @invariant()
    def checks(self) -> None:
        # this method only exists to reduce verbosity of hypothesis output
        # It cannot be called `check_invariants` because that clashes
        # with an existing method on the superclass

        # Temporarily disable read latency during invariant checks for speed
        if isinstance(self.storage, LatencyStorage):
            saved = self.storage.read_latency_ms
            self.storage.read_latency_ms = 0

        assert self.model.spec_version == getattr(self.repo, "spec_version", 1)
        self.check_list_prefix_from_root()
        self.check_tags()
        self.check_branches()
        self.check_ancestry()
        self.check_ops_log()
        self.check_repo_info()
        self.check_file_invariants()

        if isinstance(self.storage, LatencyStorage):
            self.storage.read_latency_ms = saved

    def check_list_prefix_from_root(self) -> None:
        model_list = self.model.list_prefix("")
        ice_list = self.sync_store.list_prefix("")

        assert sorted(model_list) == sorted(ice_list)

        for k in model_list:
            # need to load to dict to compare since ordering of entries might differ
            expected = json.loads(self.model[k].to_bytes())
            value = self.sync_store.get(k, default_buffer_prototype())
            assert value is not None, k
            actual = json.loads(value.to_bytes())
            actual_fv = actual.pop("fill_value")
            expected_fv = expected.pop("fill_value")
            if actual_fv != expected_fv:
                # TODO: is this right? we are losing accuracy in serialization
                np.testing.assert_allclose(actual_fv, expected_fv)
            assert actual == expected

    def check_tags(self) -> None:
        expected_tags = self.model.tags
        actual_tags = {
            tag: TagModel(commit_id=self.repo.lookup_tag(tag))
            for tag in self.repo.list_tags()
        }
        assert actual_tags == expected_tags

    def check_branches(self) -> None:
        repo_branches = {k: self.repo.lookup_branch(k) for k in self.repo.list_branches()}
        assert self.model.branch_heads == repo_branches

    def check_ancestry(self) -> None:
        for branch in self.model.branch_heads:
            ancestry = list(self.repo.ancestry(branch=branch))
            assert_ancestry_invariants(
                ancestry,
                known_commits=set(self.model.commits),
                must_contain_initial=False,
            )

        for tag in self.model.tags:
            ancestry = list(self.repo.ancestry(tag=tag))
            assert_ancestry_invariants(
                ancestry,
                known_commits=set(self.model.commits),
                must_contain_initial=False,
            )

    def check_repo_info(self) -> None:
        ver = self.model.spec_version
        if ver == 1:
            return
        elif ver == 3:
            assert self.repo.get_metadata() == self.model.metadata
            # FIXME(ic3): inspect_repo_info (deleted tags) is not supported in ic3
            return
        elif ver == 2:
            expected = "2.0"
        else:
            raise NotImplementedError()

        info = self.repo.inspect_repo_info()

        assert info["spec_version"] == expected
        assert set(info["deleted_tags"]) == self.model.deleted_tags
        metadata = dict(info["metadata"])
        if self.model.upgrade_converted:
            # the earlier values of the two flags, kept until the switch
            assert "icechunk_upgrade" in metadata
            del metadata["icechunk_upgrade"]
        assert metadata == self.model.metadata

        # the remaining fields (snapshots, branches, tags, ops_log) are checked by the other invariants

    def check_file_invariants(self) -> None:
        if Version(self.ic.__version__).major == 1:
            return

        assert self.storage is not None
        paths = set(path_and_bytes[0] for path_and_bytes in self.storage.list_objects())

        # This is complicated with repo upgrades
        snapshots = {
            p.removeprefix("snapshots/") for p in paths if p.startswith("snapshots/")
        }
        transactions = {
            p.removeprefix("transactions/")
            for p in paths
            if p.startswith("transactions/")
        }

        if self.model.spec_version >= 3:
            # Spec version 3 snapshot keys fan out (`snapshots/xx/yy/<id>`) and
            # there are no transaction logs.
            # The flat keys are Icechunk 2 files an upgrade keeps; they don't count.
            snapshot_ids = {p.rsplit("/", 1)[-1] for p in snapshots if p.count("/") == 2}
            refs = [("branch", b) for b in self.repo.list_branches()] + [
                ("tag", t) for t in self.repo.list_tags()
            ]
            for kind, name in refs:
                ancestry = (
                    self.repo.ancestry(branch=name)
                    if kind == "branch"
                    else self.repo.ancestry(tag=name)
                )
                for snap in ancestry:
                    assert snap.id in snapshot_ids, (
                        f"ancestry snapshot {snap.id} ({kind} {name!r}) has no "
                        f"snapshot file"
                    )
        elif self.model.spec_version >= 2:
            # Reads depend on this invariant. Every snapshot in every
            # ref's ancestry must have its snapshot file and its own tx
            # log. Each pruned ancestor must have its tx log. Files
            # outside the ancestry are garbage. A later GC removes them,
            # so the check ignores them.
            missing_pruned: set[str] = set()
            seen: set[str] = set()
            refs = [("branch", b) for b in self.repo.list_branches()] + [
                ("tag", t) for t in self.repo.list_tags()
            ]
            for kind, name in refs:
                ancestry = (
                    self.repo.ancestry(branch=name)
                    if kind == "branch"
                    else self.repo.ancestry(tag=name)
                )
                for snap in ancestry:
                    if snap.id in seen:
                        # All further ancestors are in `seen`.
                        break
                    seen.add(snap.id)
                    assert snap.id in snapshots, (
                        f"ancestry snapshot {snap.id} ({kind} {name!r}) has no "
                        f"snapshot file"
                    )
                    if snap.id not in self.model.v1_era_snapshots:
                        assert snap.id in transactions, (
                            f"ancestry snapshot {snap.id} ({kind} {name!r}) has "
                            f"no transaction log"
                        )
                    try:
                        tx_log = self.repo.inspect_transaction_log(snap.id)
                    except IcechunkError:
                        # V1 does not pair every snapshot with a tx log.
                        assert snap.id in self.model.v1_era_snapshots
                        continue
                    composite = tx_log.get("synthetic_composite")
                    if composite is not None:
                        missing_pruned |= set(composite["missing_tx_logs"])
            assert not missing_pruned, (
                f"pruned-ancestor tx logs referenced by ancestry snapshots are "
                f"missing: {missing_pruned}"
            )
        else:
            # V1 has no pruned refs. A tx log never outlives its snapshot file.
            assert transactions <= snapshots
            expired = any(
                isinstance(op, ExpirationRanUpdateModel) for op in self.model.ops_log
            )
            if expired:
                # V1 expire rewrites snapshot files without creating matching
                # transaction logs, so we can only assert the weaker invariant.
                assert transactions <= snapshots - {INITIAL_SNAPSHOT}
            else:
                assert snapshots - {INITIAL_SNAPSHOT} == transactions

        if self.model.spec_version >= 3:
            if not self.model.icechunk_2_files:
                assert not any(p.startswith("overwritten/") for p in paths)
        elif self.model.spec_version >= 2:
            ops = list(self.repo.ops_log())
            backups = set(
                f"overwritten/{update.backup_path}"
                for update in ops
                if update.backup_path is not None
            )
            if len(backups) > 0:
                event("backups exist")
            assert backups.issubset(paths)

    def check_ops_log(self) -> None:
        if self.model.spec_version == 1:
            return
        actual_ops = list(self.repo.ops_log())

        # ops should be strictly decreasing in both normal and migrated repos
        assert all(
            first.updated_at > second.updated_at
            for (first, second) in itertools.pairwise(actual_ops)
        )

        if self.model.migrated:
            # The model tracks RepoMigratedUpdate + all post-migration ops.
            # This is because the synthetically reconstructed ops log upon migration
            # will not match what the model has recorded.
            # Compare only the post-migration entries the model knows about.
            n = len(self.model.ops_log)
            actual_ops = actual_ops[:n]

        # non-None backup paths must be unique
        all_backups = [op.backup_path for op in actual_ops if op.backup_path is not None]
        assert len(all_backups) == len(set(all_backups))

        assert self.model.ops_log[::-1] == actual_ops
        assert isinstance(
            actual_ops[-1].kind,
            ic.UpdateType.RepoInitialized | ic.UpdateType.RepoMigrated,
        )


VersionControlTest = VersionControlStateMachine.TestCase
