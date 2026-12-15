# fs-stress

A stress test for Icechunk's filesystem storage (`filesystem_storage` in
Python, `FilesystemStorage` in Rust), the experimental backend designed to make
concurrent commits safe on local and network filesystems.

Many processes, on one or more hosts, update one Icechunk 3 repository at the
same time, while the tool kills and pauses them in the middle of their writes.
Afterwards it checks that no acknowledged update was lost and that the
repository recovers and cleans up.

We use it to qualify filesystems. If you want to run `filesystem_storage` on
your own filesystem, run it there and [send us the report](#what-to-send-us).

If you only want to test your filesystem and send us the results, follow the
shorter [testing guide](TESTING.md) instead of this README.

## What it tests

- **No lost updates, across processes and hosts.** Every acknowledged update
  must be in the final history, after the version it was based on, and the
  history may contain nothing that no worker attempted.
- **Crash and pause recovery.** Workers are killed with `SIGKILL` and paused
  at points inside each write, and each host also kills one of its workers
  from outside every few seconds. No writer holds anything across writes, so
  the remaining writers must keep making progress whatever the dead and
  paused ones left behind. After the run, a fresh writer must succeed within
  10 s.
- **Modes**. Storage mode uses the filesystem storage directly, for high
  concurrency; repository mode uses the full Icechunk API, a higher level
  check at the price of less concurrency. See [Modes](#modes).
- **Status holds**, in repository mode with `--readonly-every`: no change
  lands while the status is `ReadOnly`.
- **References.** In repository mode, every object the current version
  reaches exists after the run: snapshot objects, pages and chunks.
- **Sweeping.** After the run, `verify` plants entries the sweep and GC must
  never delete (canaries), sets the modification time of every staging file
  25 hours into the past and sweeps them: with the storage's own sweep in
  storage mode, with garbage collection in repository mode. Then the storage
  root may hold only Icechunk 3's directories (`catalog/`, `snapshots/`,
  `nodes/`, `chunk-refs/`, `indexes/`, `chunks/`) and `recent`, no staging
  file anywhere, and every canary must still be there. With `--gc` the GC
  worker also checks the sweep during the run, see [Modes](#modes).

## Requirements

- **Linux** on every host. The tool is Unix-only; on other Unix systems its
  results are informative only (see below).
- **One filesystem, mounted on every host.** The mount path may differ from
  host to host: every command takes the run root's path as this host sees it
  (`--root`). The filesystem needs hard links whose `EEXIST` the server
  decides, and atomic rename over a file; the backend doesn't check for them.
- **Synchronised clocks** (NTP) for runs on several hosts: the stall and
  start-skew checks compare timestamps from different hosts.
- **The Rust toolchain** ([rustup](https://rustup.rs)), on every host or on a
  build machine with the same architecture and C library.
- **Disk and memory.** See [Safety notes](#safety-notes).

The [storage guide](../icechunk-python/docs/docs/guides/storage.md#requirements-and-limits-of-filesystem_storage)
lists the backend's requirements and limits.

## Building

On every host:

```sh
git clone https://github.com/earth-mover/icechunk
cd icechunk
cargo build --release -p icechunk-fs-stress
```

The binary is `target/release/fs-stress`. Build every host from the same
commit: the tool doesn't check that all hosts run the same build.

Alternatively, build one fully static binary and copy it to every x86_64
Linux host, whatever its C library. It needs the
[development environment](https://icechunk.io/en/latest/reference/contributing/#setting-up-your-development-environment),
Rust's `x86_64-unknown-linux-musl` target and a musl C compiler (with rustup on
Debian or Ubuntu: `rustup target add x86_64-unknown-linux-musl` and
`apt install musl-tools`; the repository's Nix dev shell has both):

```sh
CC_x86_64_unknown_linux_musl=musl-gcc just fs-stress-static
```

In the Nix dev shell, run `just fs-stress-static` without the variable.

It prints the binary's path and its sha256.

## Single host

```sh
fs-stress run --root /path/on/fs/stress-1 --mode storage
```

`run` creates the run root, runs this host's workers for `--duration`
(default 1 minute), waits for them to exit and verifies the result. It takes
the same [knobs](#knobs) as `init`, without `--hosts`.

Progress goes to stderr: the estimated data volume, a status line every
`--progress-every` (default `5s`, `0` turns it off), the wind-down, and the
phases of the check. Stdout gets only the final summary and what to do next.
The workers' own stderr, with Icechunk's warnings and any panic, goes to
`R/stderr/<tag>.txt`. The exit code is 0 for a pass, 1 for a failure, 3 for
an error of the tool itself or its setup.

## Several hosts

1. **On one host**, create the run root:

   ```sh
   fs-stress init --root /path/on/fs/stress-1 --hosts 3 --mode storage
   ```

   It prints the estimated data volume.

2. **On every host**, start the workers. Each host passes the run root's path
   as it sees it. In separate terminals:

   ```sh
   fs-stress workers --root /path/on/fs/stress-1
   ```

   With ssh:

   ```sh
   for h in a b c; do ssh $h /path/fs-stress workers --root /path/on/fs/stress-1 & done; wait
   ```

   With Slurm, one task per node:

   ```sh
   srun -N 3 --ntasks-per-node=1 /path/fs-stress workers --root /path/on/fs/stress-1
   ```

   Each host registers and waits. Once `--hosts` hosts have registered, they
   all start working at once. Every host runs for `--duration` from the moment
   it sees the go, then waits for its workers and writes its `done/` entry.
   `workers` and `verify` print progress to stderr, like `run`.

3. **On one host**, once the others finished, check the run:

   ```sh
   fs-stress verify --root /path/on/fs/stress-1
   ```

Details:

- **Host names.** A host's tag defaults to `<hostname>-<pid>`; `--tag`
  overrides it. `workers --workers` overrides the run's workers per host for
  this host.
- **Stopping early.** `fs-stress stop --root R` tells every host to stop; they
  notice within a second. Hosts still waiting for the go exit with code 2.
  `verify` still checks a stopped run.
- **Exit codes.** `workers`: 0, 2 for a late host, 1 for other errors.
  `verify`: 0 for a pass, 1 for violations, 3 for errors of the tool or its
  setup. A report whose only violations are `Harness` ones exits with 3. With
  hosts still missing, every violation is provisional: a host that is still
  writing can make the others look wrong. The summary then says
  "provisional: hosts still missing (…)" and `verify` exits with 3; verify
  again once they finished.

## Qualification

`fs-stress qualify` runs the fixed test we use to qualify a filesystem: a
storage-mode run, then a repository-mode run, checked together into one
result. Please run it unchanged.

On one host:

```sh
fs-stress qualify run --root /path/on/fs/qualify-1
```

On several hosts, as in [Several hosts](#several-hosts):

```sh
fs-stress qualify init --root /path/on/fs/qualify-1 --hosts 3   # on one host
fs-stress qualify workers --root /path/on/fs/qualify-1          # on every host
fs-stress qualify verify --root /path/on/fs/qualify-1           # on one host, at the end
```

`qualify workers` takes part in the storage-mode run, then in the
repository-mode run, even if the first went wrong, with the same tag in both.
The repository-mode run starts once every host registered for it, or 10
minutes after a host registered, with the hosts registered by then; the
summary names the hosts missing from it. `qualify stop --root R` stops both
runs.

`qualify` keeps its output short, for people who don't know the test: on
stderr, a line every 10 seconds with the time left (`Run 1 of 2: 2m 30s of 5m
done, about 13 min left`) and the hosts it is waiting for, each line after
the host name for `qualify workers` (`[host2] Run 1 of 2: …`). The status lines
that `workers` and `verify` print go to `R/<run>/progress/<tag>.txt`, one
file per host, and `R/<run>/progress/verify.txt`, each line with its time.
The workers' warnings go to `R/<run>/stderr/<tag>.txt`.

| | Storage mode | Repository mode |
|---|---|---|
| Duration | 5m | 10m |
| GC | | on, default margin and interval |
| `--external-kill-every` | 10s | 10s |
| `--readonly-every` | | 10s |

Every other setting keeps its default. Only `--hosts` (`init`), `--workers`
(workers per host, default 8) and `--max-backoff` (default 100ms) can change.

The whole qualification needs up to about 10 GB of free space on the
filesystem under test, whatever the number of hosts and workers: mostly the
catalog roots, one file per change, which GC keeps.

`qualify verify` (and `qualify run`) verifies each run as `verify` does, then
writes the combined summary to `R/summary.txt`: the overall result and the
build, each run's summary, the hosts missing from the second run, and what to
do next. It prints the result in short: the overall result, the build, a
line per run (passed, how many problems it found, or why it has no result),
the notes that matter to whoever runs it (a changed preset, other builds,
hosts that started seconds apart by their clocks), where the full summary is,
and what to do next. A run
that hasn't started yet makes the result provisional: run `qualify verify`
again once every host finished. A second `qualify verify` refuses a run
already verified fully, as `verify` does, and shows its earlier report.

Exit codes. `qualify workers`: 1 if either run hit an error, else 2 if this
host was too late for either run, else 0. `qualify verify` and `qualify run`:
1 if either run failed, else 3 if either is an error or provisional, else 0.

```
R/qualify.json      the preset, hosts, workers, max back-off, the build
R/storage-mode/     the storage-mode run root, with progress/ and stderr/
R/repository-mode/  the repository-mode run root, with progress/ and stderr/
R/summary.txt       the combined summary
```

## Driving several hosts from one machine

`scripts/remote.sh` runs the procedure above over ssh from a control machine
that doesn't need the filesystem: it copies the binary, checks the hosts,
creates the run root, starts `workers` on every host, verifies, and copies
the results back. It can also inject network faults on one host during the
run. `scripts/remote.sh --help` summarises its options and commands. To try it
on Lustre, BeeGFS, CephFS, NFS and GPFS without a cluster, the
[VM lab](vms/README.md) creates servers and client hosts on one Linux machine
and runs `remote.sh` on them.

### What it needs

- Bash on the control machine, and non-interactive ssh (keys, no password
  prompt) to every host.
- The filesystem mounted at **the same path on every host**.
- One binary that runs on every host: build it with `just fs-stress-static`.
- `chronyc` on the hosts, for the clock check (without it you only get a
  warning).
- For network faults, on the fault host only: passwordless `sudo`, `nft`
  (nftables), `tc` (iproute-tc) and `ss`.

### Options

These come before the command:

| Option | Default | Meaning |
| --- | --- | --- |
| `--hosts "HOST…"` | required | ssh destinations, space-separated: `"user@host1 user@host2"` |
| `--results DIR` | required by `run`, `matrix`, `selftest` | local directory for the fetched results |
| `--ssh-opts "OPTS"` | `-o BatchMode=yes -o ConnectTimeout=10` | options for every `ssh` and `scp` |

The first host in `--hosts` runs `init`, `verify` and `selftest`.

```sh
just fs-stress-static
r() { scripts/remote.sh --hosts "user@node1 user@node2" --results ~/fs-stress-results "$@"; }
r deploy target/x86_64-unknown-linux-musl/fs-stress-dist/fs-stress
r preflight /mnt/nfs
r run /mnt/nfs storage --duration 2m
r matrix /mnt/nfs /mnt/lustre -- --duration 2m
```

### Commands

- **`deploy BINARY`** copies `BINARY` to `~/fs-stress` on every host and
  checks its sha256 there.
- **`preflight MOUNT`** checks, on every host: the binary is there and the
  same as on the first host; `MOUNT` is a mount point of the same filesystem
  type as on the first host; `MOUNT/fs-stress/` is writable; the clock is
  within 100 ms of NTP. It prints each host's filesystem type, clock offset
  and free space. Each check gives up after 30 s, so a mount whose server is
  down fails the preflight instead of hanging it. When `run` or `matrix`
  preflights with network faults on, it also checks the fault host's tools
  and removes leftover faults.
- **`run [NET…] MOUNT MODE [ARGS…]`** runs `preflight`, then `init` on the
  first host with `--hosts` set to the number of hosts and `ARGS`, then
  `workers` on every host in parallel, then `verify` on the first host. It
  fetches the
  results, then deletes the run root if both the workers and `verify`
  succeeded, and keeps it otherwise. The run root is
  `MOUNT/fs-stress/<mount name>-<mode>-<timestamp>`. Progress goes to stderr,
  each line prefixed with its host; the summary goes to stdout. The exit code
  is `verify`'s, or 1 if a host's `workers` failed. `NET` are the
  [network fault](#network-faults) options; everything after `MODE` goes to
  `init`.
- **`matrix [--modes "MODE…"] [NET…] MOUNT… [-- ARGS…]`** runs `run` for each
  mount and each mode (default: `storage repository`), one at a time, and
  goes on after a failure. At the end it prints a table of `PASS`, `FAIL` or
  `ERROR (exit N)` per run, and saves it as `matrix-<timestamp>.txt` in the
  results directory. It exits with 1 if any run didn't pass.
- **`selftest MOUNT [ARGS…]`** runs `selftest` on the first host with its root
  parent under `MOUNT/fs-stress/`, and saves its output.
- **`net-clean [--net-host N]`** stops a leftover fault loop on the fault host
  and removes its rules and its netem queue.

`^C` during a `run` tells the hosts to stop (`fs-stress stop`), and `verify`
then checks the stopped run. Nothing bounds a run itself: if a server goes
down mid-run, the workers block with it. Run one `run` or `matrix` at a time:
runs on the same hosts slow each other down and make the stall and starvation
checks meaningless.

### Results

Each run writes `<results>/<mount name>-<mode>-<timestamp>/`:

| File | Content |
| --- | --- |
| `meta.txt` | mount, mode, arguments, hosts, run root, binary sha256, network faults, exit codes |
| `summary.txt` | the summary `verify` printed |
| `report.json`, `run.json`, `control`, `go`, `hosts/`, `done/`, `stderr/` | copied from the run root |
| `logs.tar.gz` | the run root's `logs/`, for every run |
| `init.log`, `workers-<i>.log`, `verify.log` | output of each step; `workers-<i>.log` is host `i` (0-based), whose workers' stderr is in `stderr/` |
| `net-faults.log`, `net-before.txt`, `net-after.txt` | with network faults: the loop's output and the fault host's TCP and NFS client counters before and after |

### Network faults

They test the protocol's handling of lost replies: a client whose connection
breaks resends its outstanding requests, and a resent `link` or `rename` that
already happened on the server can come back as `EEXIST` or `ENOENT`. The
faults run on one host, from just after `init` until its workers finish, so
`verify` runs on a healthy network. `run` and `matrix` take these options
before their mounts:

| Option | Default | Meaning |
| --- | --- | --- |
| `--net-reset-every S` | off | seconds between connection resets, jittered between 0.5× and 1.5× |
| `--net-outage S` | `0` | seconds after each reset in which new connections are refused |
| `--netem "ARGS"` | off | `tc netem` arguments for outgoing traffic, e.g. `"delay 5ms 2ms loss 1%"` |
| `--net-host N` | the last host | which host gets the faults, 1-based |

Network faults are on when `--net-reset-every` or `--netem` is given:

```sh
scripts/remote.sh --hosts "…" --results … run --net-reset-every 15 /mnt/nfs storage
```

- **What they hit.** All TCP from the fault host to the control machine's
  /24, as the fault host sees the control machine's address, except the
  control machine itself, so the ssh sessions survive. The file servers must
  be in that /24. The faults hit every filesystem mounted on the fault host,
  not only the one under test, and its connections to the other hosts too:
  GPFS daemons, for example, talk to each other directly and log
  "Connection reset by peer" on the other hosts.
- **A reset** kills the fault host's live connections to them with `ss -K`;
  the kernel clients reconnect on their next request. With
  `--net-outage`, an `nft` rule also refuses new connections with a
  TCP reset for that long.
- **Netem** delays, drops or reorders outgoing packets. Over TCP, loss only
  slows the client down: TCP retransmits the packets, and no RPC reply is
  lost.
- **Cleanup.** The loop runs as root under a trap that removes its `nft`
  table and netem queue, stops when the run's workers are done, and in any
  case after 2 hours. `preflight` and `net-clean` remove what a killed loop
  left.

Start with resets every 15 s and nothing else. Kernel clients back off for
seconds after a refused reconnect, so frequent resets, an outage or packet
loss can keep the fault host from committing at all; the report then shows it
as `Starved`. A `LostReplyConflict` warning means a lost reply reached a
create. The file servers often hide lost replies: an NFS server's
duplicate-request cache answers a resent request with the reply it already
sent, and Lustre and CephFS reconstruct replies on resend.

## Knobs

`init` and `run` take these flags. Durations are written `500ms`, `5s`, `2m`
or `1h`.

| Flag | Default | Meaning |
| --- | --- | --- |
| `--mode` | required | `storage` or `repository`, see [Modes](#modes) |
| `--hosts` | required (`init` only) | how many hosts run `workers` |
| `--duration` | `1m` | how long each host runs its workers |
| `--no-fsync` | fsync on | don't fsync storage writes |
| `--workers` | `8` | worker processes per host |
| `--kill-p` | `0.005` | probability of a kill at each fault point an attempt passes |
| `--pause-p` | `0.005` | probability of a pause at each fault point |
| `--pause` | `2s` | length of a pause |
| `--fault-points` | `Staged,Placed,Confirmed` | where kills and pauses happen; also `NamesSynced` |
| `--external-kill-every` | `3s` | how often each host kills one of its workers (never the status toggler), or `off` |
| `--payload-bytes` | `1024` | storage mode: random padding per root |
| `--chunk-bytes` | `1024` | repository mode: chunk size |
| `--gc` | off | repository mode: run expiration and garbage collection during the run |
| `--gc-every` | `5s` | how often expiration and GC run |
| `--gc-margin` | `3 × pause + 3m` | expiration and GC remove what is older than this; must be shorter than `--duration` |
| `--initial-backoff` | `10ms` | repository mode: first wait before retrying a conflicting update |
| `--max-backoff` | `100ms` | repository mode: longest wait before retrying a conflicting update |
| `--readonly-every` | off | repository mode: how often the status toggler sets the status `ReadOnly` |
| `--readonly-hold` | `3s` | how long the status toggler holds `ReadOnly`; shorter than `--readonly-every` and the 30 s stall threshold |

The fault points are steps of a storage write or confirm:

| Point | After |
| --- | --- |
| `Staged` | the object is written to a staging file next to its key |
| `Placed` | the object is in place: linked, renamed or created |
| `NamesSynced` | the directories on its path are fsynced |
| `Confirmed` | a writer's confirm found the object present and durable, before the writer acknowledges its update or builds on another's |

**`--pause`.** A paused writer holds nothing, so the others keep committing
and the paused one comes back on a stale base: that is the race the pauses
are for. A worker killed after `Staged` leaves its staging file until the
sweep deletes it. The stall threshold is 30 s.

**`--duration`.** Each kind of fault must fire a minimum number of times,
otherwise the run fails with `FaultFloor`: 3 in-window kills, 3 pauses, 10
external kills, and 1 kill or pause at each fault point. A kind you turn off
(`--kill-p 0`, `--pause-p 0`, `--external-kill-every off`) has no minimum.
With the defaults the external kills alone need about 35 seconds. Kills and
pauses inside the protocol depend on how many updates the filesystem
sustains, which is lower on network filesystems. Keep the default minute or
longer, and raise it when `FaultFloor` says so. Runs of an hour or more find
rarer races; check the data volume first.

**`--initial-backoff` and `--max-backoff`** (repository mode) are the retry
back-off of the repository's own conflicting updates (`repo_update_retries`):
each retry waits longer, from the initial value up to the maximum. Short
waits keep many writers racing for the same version, which is what the test
is after, but every retry costs metadata operations. On a shared production
filesystem you may raise `--max-backoff`, for example to `1s`, to reduce the
load on the file server, at the cost of fewer races. In storage mode a worker
that lost a race waits a random 1 to 10 ms before its next attempt.

## Modes

- **`storage`** exercises the backend's create-only writes directly, with
  Icechunk 3's commit protocol. Every worker races to create the next
  catalog root, `catalog/roots/<xx>/<yy>/<n>`, with a create-only write. A
  root names its writer, the attempt and the root it builds on, `n - 1`,
  carries a fresh token and the token of the root below, and random padding.
  Before each attempt the worker probes above the root it found before, or
  above `recent` if that is newer, and confirms the newest root. After each
  create it confirms the root: its own is acknowledged and copied to
  `recent`, best effort; another's is a conflict; none is created again,
  then "not applied". Each host also runs a reader, which finds the current
  root the same way every 20 ms and logs it. `verify` checks that the roots
  form one chain from `catalog/created`'s first one, each held by the
  attempt acknowledged for it, that every root a reader saw is unchanged,
  and that readers never went back.
- **`repository`** goes through Icechunk's repository API. Workers commit to
  their own branch (55 %), commit to `main` with rebase (30 %), tag a
  snapshot of their branch (9 %), delete one of their tags (4 %), or delete
  their branch and create it again (2 %); every commit overwrites one chunk.
  `verify` checks the ancestry of every branch and of `main`, every tag, and
  reads back the chunk of every acknowledged commit that is still reachable.

The first participant, in sorted order, also runs these, killed and
restarted like any other worker, except that external kills spare the
status toggler:

- **`--gc`** (repository mode): a worker that, every `--gc-every`, expires
  the snapshots older than `--gc-margin` and then collects garbage, while
  the other workers commit. Expired and deleted commits are excused only
  where the expiration or deletion explains them. A commit that started
  before GC's cutoff and lands after it can reference what GC deleted, so the
  margin must exceed the longest commit: on a shared filesystem under load,
  over a minute. `init` refuses a `--duration` not longer than the margin,
  since GC would delete nothing. Before each GC the worker also plants, next
  to `recent` and in a directory at the bottom of `chunks/` and of each
  `catalog/` tree, a staging file aged past the sweep's and GC's cutoffs, a
  young one and, below the top, a canary, then lists those directories
  through the storage. The aged plants must be gone once a later GC is
  acknowledged, the young ones must survive every GC that ends within 23
  hours of them (the sweep's 24-hour floor, less an hour for the file
  server's clock; a killed GC ends by the next GC worker's start or the
  host's wind-down), the canaries also `verify`'s sweep, and no listing may
  show a staging file.
- **`--readonly-every`** (repository mode only: storage-mode workers write
  catalog roots below Icechunk's status check): the status toggler, which sets
  the status `ReadOnly`, holds it for `--readonly-hold`, logs the current
  version and sets it `Online` again. Writers are refused meanwhile, and the
  current version at the end of the hold must be the `ReadOnly` change's.
  If it dies during a hold, `verify` sets the status `Online` and notes it.

`scripts/remote.sh matrix` turns on the status toggler (`10s`) in repository
mode.

## Reading the report

`verify` and `run` print a summary and write the full report to
`report.json` in the run root, and what they printed to `summary.txt`. The
first line says `PASS` or `FAIL`. Then come the build (the Icechunk version
and the commit fs-stress was built from, as `fs-stress --version` shows it),
with a note if some hosts ran a different build; the hosts with their
filesystem type, local or network; the operation counts and faults fired;
violations; warnings; how long the recovery write took; and notes. Last comes
what to do next.

Conflicts are normal: all workers race for the same root or branch, and most
attempts lose. The counts are in the stats. "Refused" counts operations the
repository's status refused: writers during a `ReadOnly` hold. An attempt
without an outcome ("unresolved") belongs to a killed worker. "Failed before
intent" counts storage-mode attempts that couldn't find the current root, so
they never tried to create one; see `AttemptFailures` below. "Roots or
commits" counts the catalog roots in storage mode and the commits that
landed in repository mode.

More lines, when they apply:

- `contention:` repository mode: the commits in `main`'s ancestry that
  rebased before landing, and how many workers committed to `main`.
- `GC sweep:` repository mode with `--gc`: the leftovers the acknowledged GCs
  swept, and how many planted staging files were checked: aged ones, which
  must be gone, and young ones, which must be kept.
- `status toggler:` the status toggler's `ReadOnly` holds.

A filesystem counts as a network filesystem unless its type is a known local
one: ext2/3/4, XFS, Btrfs, ZFS, tmpfs, F2FS, bcachefs, overlay, vfat, exFAT,
JFS, NILFS2, APFS or HFS. An unknown type counts as network. If
any host is on a network filesystem, the whole run is judged as one.

### Violations: the run failed

- **`LostUpdate`**: an acknowledged update is missing from the final history
  or follows a version other than its base, or an acknowledged deletion
  didn't remove what it deleted. This is what the tool exists to find.
- **`DoubleAck`**: storage mode: two attempts were acknowledged for one root.
- **`Phantom`**: the history contains a root, snapshot or tag that no worker
  attempted.
- **`FalseConflict`**: on a local filesystem, an update that reported a
  conflict landed anyway, or a commit to `main` landed twice because its
  rebase ran into its own first landing.
- **`BrokenChain`**: storage mode: `catalog/created` is missing or
  malformed, the roots aren't contiguous from its first one, a root isn't
  built on the one before it, on its token or on its change, doesn't decode
  or isn't at its path, or a root a reader saw changed or vanished.
- **`NotAppliedLanded`**: an update that reported "not applied" landed.
- **`CatalogCorrupted`**: a writer, or the recovery write, found the
  catalog's history forked: a root not built on the token of the confirmed
  root below it.
- **`ReaderWentBack`**: storage mode: a reader found an older root than one
  it found before, without dropping that one as no longer in the history.
- **`StaleRead`**: storage mode, on a local filesystem: a reader's search
  found a root older than one acknowledged, by more than the clock
  allowance, before the search began.
- **`MisreportedCreate`**: storage mode, on a local filesystem: the storage
  answered that a create-only write created a root that holds another
  attempt, or that the root existed when it holds the attempt's own. The
  writer's confirm hides both from every other check.
- **`RecentNamesNoRoot`**: storage mode: `recent` doesn't hold exactly the
  bytes of the root it names.
- **`BrokenHistory`**: repository mode: the history can't be rebuilt: a
  missing snapshot object, a cycle, an unparsable commit message.
- **`Stall`**: on a local filesystem, no worker got an update acknowledged for
  longer than the stall threshold.
- **`FaultFloor`**: a kind of fault fired fewer times than required, so the
  run didn't exercise recovery enough. The message says which flag to raise.
- **`Recovery`**: after the run, a fresh writer couldn't update within its
  deadline, setting the status `Online` failed, or aging or sweeping the
  repository failed.
- **`Leftovers`**: after aging and sweeping, the storage root holds something
  other than Icechunk 3's directories and `recent`, or a temporary file of
  the storage anywhere: a staging file (`<name>.staging.<id>`), or a settle
  or time file (`.tmp.settle.<id>`, `.tmp.time.<id>`). `.nfs*` files, which an NFS client keeps
  for a while after a deletion, are ignored.
- **`DataMismatch`**: repository mode: the chunk of an acknowledged commit,
  on a worker branch or on `main`, reads back with the wrong content or can't
  be read.
- **`DeletedUnrecognized`**: the sweep or GC deleted a canary: an entry it
  doesn't recognize, such as an unknown name or an object id that isn't at
  its canonical key.
- **`UnsweptStaging`**: with `--gc`: a staging file planted aged past the
  sweep's cutoff was still there after a later GC was acknowledged.
- **`DeletedYoungStaging`**: with `--gc`: a GC deleted a planted staging file
  younger than the sweep's cutoff, as it would delete a write in flight.
- **`ListedStaging`**: with `--gc`: a listing through the storage showed a
  staging file.
- **`ChangeDuringReadOnlyHold`**: a change landed during a `ReadOnly` hold of
  the status toggler, or right after its `ReadOnly` change: the current
  version at the end of the hold wasn't the `ReadOnly` change's.
- **`DanglingReference`**: repository mode: the current version references a
  snapshot object, page or chunk that doesn't exist. See
  `GcCutoffAfterSessionStart` for the one exception.
- **`Harness`**: the tool itself failed: malformed logs, a missing `done/`
  entry, a run that never started, a storage root that doesn't exist or holds
  no repository, or a run in which no operation of the workers landed (they
  worked on another storage root, or none). It says nothing about the
  filesystem.

### Warnings

- **`LostReplyConflict`**: on a network filesystem, an update that reported a
  conflict landed anyway: a lost reply to its create, resent, found the
  object it had already created. Nothing is lost. On a local filesystem the
  same thing is a `FalseConflict`.
- **`AmbiguousErrorLanded`**: an update that reported an error, such as
  "outcome unknown", rather than a conflict or "not applied", landed anyway.
  An error doesn't say whether the update happened, so this is always a
  warning.
- **`StaleRead`**, **`MisreportedCreate`**: the violations, on a network
  filesystem. A lookup can miss a new root while the client caches the
  directory, a resent create can answer that its own root existed, and a
  server crash can lose a created root.
- **`Stall`**: on a network filesystem, no worker got an update acknowledged
  for longer than the stall threshold. Network filesystems can freeze for a
  while, for example during a server failover.
- **`StartSkew`**: hosts saw the go more than 2 s apart: slow polling of the
  shared directory, or clocks out of sync.
- **`Starved`**: one host went much longer without an acknowledged update than
  the run as a whole.
- **`Stragglers`**: workers still running at their host's wind-down deadline,
  which were then killed.
- **`AttemptFailures`**: storage mode: attempts and reads that failed finding
  the current root, before logging their intent, with the first few messages.
  They change nothing, so no other check sees them.
- **`NoRebases`**: repository mode: several workers committed to `main`, but
  no commit in its ancestry rebased, so the run may not have exercised
  contention.
- **`GcCutoffAfterSessionStart`**: repository mode with `--gc`: a commit
  started before a GC's cutoff and was still running when that GC began, by
  more than the clock allowance on both counts, and the GC may have landed
  (its outcome isn't a conflict or a refusal). The run broke GC's
  precondition: the cutoff must be earlier than the start of every session
  that may still commit. A storage stall longer than `--gc-margin` does this.
  That GC may have deleted the commit's objects, so the warning lists, and
  excuses, the missing objects the commit wrote: its snapshot object, and the
  pages and chunks it reaches that its parent doesn't (only the snapshot
  object if the parent's own objects can't all be read). These would
  otherwise be `DanglingReference`, `BrokenHistory` or `DataMismatch`
  violations, in this commit or in a later one that inherited them. Any other
  missing object, and wrong bytes, are still violations. A larger
  `--gc-margin` avoids this warning.

## Selftest

Optional. `selftest` shows that the checks would notice a broken storage on
your filesystem, rather than passing because they can't see anything:

```sh
fs-stress selftest --root-parent /path/on/fs/selftest
```

On this host only, it runs one case per sabotaged step, in each mode
(`--mode storage|repository|both`, default both) that can detect it, and a
control case that must pass:

| Case | Modes | Expected |
| --- | --- | --- |
| `create-overwrites`: a create-only write replaces an existing object | both | `LostUpdate`, `DoubleAck`, `BrokenChain`, `BrokenHistory`, `CatalogCorrupted` or `MisreportedCreate` |
| `create-ignores-existing`: a create that finds the object reports success without comparing bytes | storage | `MisreportedCreate` |
| `create-reports-exists`: a create that placed its object reports that it existed | storage | `MisreportedCreate` |
| `sweep-ignores-cutoff`: GC's sweep deletes staging files of any age | repository | `DeletedYoungStaging` |
| `listing-shows-staging`: listings include staging files | repository | `ListedStaging` |
| `reader-no-probe`: readers take `recent`'s root without probing above it | storage | `ReaderWentBack` or `StaleRead` |
| `kill-after-link`: no sabotage; writers are killed right after placing an object, with probability 0.02 | both | none: the run passes |

The writer's confirm after each create finds the root that is there, so a
misreported create changes nothing above the storage: only storage mode,
which logs the storage's answers, sees it. These break crash durability or
the protocol's crash recovery, which only an OS or server crash shows;
`selftest` lists them as not run:

| Sabotage | What it breaks |
| --- | --- |
| `skip-settle` | writes and confirms skip the settle |
| `skip-second-read` | a confirm takes its first read |
| `skip-list-check` | a confirm skips the listing |
| `skip-top-confirm` | storage mode: the search takes the newest root unconfirmed |
| `fixed-token` | storage mode: a root's token depends only on its number, so roots of different changes at one number share it. A root a crash lost and another change replaced then passes the base-token check of the root built on the lost one: writers build on the fork instead of failing with `CatalogCorrupted`. After such a crash, `BrokenChain` shows it: the root above is built on a change the root below doesn't hold |

Writers pause after placing an object, and in the sabotage cases after a
confirm found one, so that others race them on stale bases; the supervisor
restarts killed workers. Under `reader-no-probe` they pause before placing
an object instead, so that `recent` goes back. The two repository-only
cases run with a GC every second whose margin outlasts the run, so it
deletes only leftovers. A sabotage case is *detected* when the sabotage
fired and the run failed with one of its violations, or the repository is
too damaged to read. The control case *passes* when kills fired and the run
passed.

Cases run for `--duration` (default `20s`). The run roots of cases that
behaved as expected are deleted; the others are kept and printed. The exit
code is 0 if every case behaved as expected, 1 if a sabotage was missed or
the control failed, 3 if a case couldn't be run.

## What to send us

```sh
fs-stress bundle --root /path/on/fs/stress-1
```

This packs the results into one file,
`fs-stress-<pass|fail>-<UTC time>.tar.gz` in the current directory, and
prints its path and size. `--output FILE` names another file; `bundle` never
overwrites one. It takes a run root or a qualification's root. Send the file
in the #icechunk channel of the
[Earthmover community Slack](https://join.slack.com/t/earthmover-community/shared_invite/zt-2cwje92ir-xU3CfdG8BI~4CJOJy~sceQ)
or in a direct message to an Icechunk developer there, or open an
[issue](https://github.com/earth-mover/icechunk/issues) without attaching it,
and we'll contact you with a private way to send it. Tell us anything unusual
about the setup (mount options, server, load).

The file holds every file under the root (`run.json`, `control`, `go`,
`hosts/`, `done/`, `logs/`, `progress/`, `stderr/`, `report.json`,
`summary.txt`, `qualify.json`), but none of the repository's data under
`storage/`, and no earlier bundles. If any run didn't pass or has no report,
the file also holds every repository's `recent` and `catalog/`, but only the
newest catalog roots, up to 64 MiB of them per repository, and a listing,
`storage-listing.txt`: every entry under `storage/` with its size and
modification time. A failed qualification's file is typically 100 to 170 MB.
`bundle.json` gives the fs-stress build, when and with which command the file
was made, the catalog roots left out with their sizes, and the files left out:
symbolic links, other files that aren't regular files, and files that vanished
or failed to read.

**The file identifies your systems.** It contains hostnames, the
filesystem's mount line (which includes the file server's name and the
export path), kernel versions, the filesystem type and the path of the run
root. `bundle` removes none of it. If you'd rather not share these details
publicly, send the file privately: in a direct message to an Icechunk
developer on Slack, or open an issue without it and we'll contact you.

## Cleanup

```sh
rm -rf /path/on/fs/stress-1
```

The tool writes nothing outside the run root, needs no privileges, and kills
only processes it started itself.

## Safety notes

- **Never point it at a real repository.** `init` and `run` refuse a run root
  that isn't empty, and create a new repository under `storage/`.
- **Disk.** `init` prints an upper bound on the data volume. Every catalog
  root stays, one per change:
  - storage mode, at 1000 operations per second per worker: the padding plus
    4 KiB per root;
  - repository mode, at 20 changes per second per worker: the chunk plus
    8 KiB per commit, and per root 96 KiB plus 64 bytes for each tag so far,
    so the roots grow with the square of the run's length. A local 10-minute
    run left 30,000 roots of 50 to 125 KB.
- **Memory.** `verify` holds every worker's log records in memory, and in
  storage mode every root, padding included.

## The run root

```
R/run.json          configuration, written by init
R/control           wait, go with the participants, or stop
R/go                participant list, decided by one host at the go
R/hosts/<tag>.json  each registered host: hostname, kernel, mount line, fs type,
                    the fs-stress build
R/done/<tag>.json   each finished host
R/logs/             logs, one JSON record per line:
  <tag>.<slot>.<n>.log   worker <slot>'s incarnation n: 0, 1, … for writers,
                         reader for storage mode's reader, gc and toggler
                         for the GC worker and the status toggler
  <tag>.supervisor.log   the host's supervisor: spawns and external kills
  verify.recovery.0.log  verify's recovery write
R/stderr/<tag>.txt  the stderr of the host's workers: warnings and panics
R/storage/          the repository
R/report.json       written by verify
R/summary.txt       what verify printed
```

The host tags `init` and `verify` are reserved, and so is the slot
`supervisor`.

Nothing in the run root records where the filesystem is mounted on each host,
apart from the mount line in `hosts/*.json`, which is informational.

## Development

From the repository root, with the dev profile:

- `just fs-stress [mode] [parent] [args…]`: a single-host `run` in a new run
  root under `parent` (default `$TMPDIR`), with `args` passed on to `run`.
  The run root is deleted if the run passes and kept, with its path printed,
  if it fails.
- `just fs-stress-selftest [parent] [args…]`: `selftest` under `parent`.
- `just fs-stress-process-tests`: the ignored tests that spawn stress
  processes. `just test` runs the others.
- `just fs-stress-static`: the static binary for other hosts.
- `scripts/remote.sh`: see
  [Driving several hosts from one machine](#driving-several-hosts-from-one-machine).
- `vms/lab.sh`: a lab of libvirt VMs serving Lustre, BeeGFS, CephFS, NFS
  and GPFS to client VMs; see [its README](vms/README.md).

The scheduled CI runs `just fs-stress-process-tests` and short storage and
repository mode `just fs-stress` runs; none of the others run in CI.
