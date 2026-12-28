# Gating tests for the filesystem commit protocol

Small scripts that check, on the lab, the filesystem behaviour the commit
protocol depends on. They use plain `ln`, reads, settles and listings, not
Icechunk. Run them from the host, in this directory, on an idle lab: they
hard-reset server VMs and cut client1 (A, the writer) off from a server with
`nft`. client2 (B) observes.

| Script | Checks | Pass |
| --- | --- | --- |
| `lost-link-lustre.sh lost` | A link lost in an MDS crash, after B read it | B's settle and listing don't show it |
| `lost-link-lustre.sh control` | Same, with the link committed | It's listed |
| `lost-link-lustre.sh settle` | B settles after reading, then the crash | It's listed |
| `lustre-syncs.sh` | Which fsyncs reach the MDT | settle +1; directory fsync +0 on 2.16 and later |
| `lost-link-nfs.sh VERS lost` | A link lost in a knfsd crash, after B read it | B's listing doesn't show it (B's reads may) |
| `lost-link-nfs.sh VERS control` | Same, after A's reply | It's listed |
| `lost-link-nfs.sh VERS settle` | B settles, A never gets its reply | It's listed |

The NFS scripts need a temporary delayed export on nfs-srv; the lab's own
exports are untouched:

```sh
../lab.sh ssh nfs-srv 'cat > delayed-export.sh && sync' < delayed-export.sh
../lab.sh ssh nfs-srv sudo bash delayed-export.sh init ext4   # or xfs
./lost-link-nfs.sh 4.2 lost
../lab.sh ssh nfs-srv sudo bash delayed-export.sh down
```

A Lustre run takes about 6 minutes (recovery waits 300 s for A); an NFS run
about 2 (the grace period). After an NFS run, A's blocked `ln` is retried
once A is reconnected and may land later. Unmount `/mnt/gate-*` on the
clients before `delayed-export.sh init` or `down`.
