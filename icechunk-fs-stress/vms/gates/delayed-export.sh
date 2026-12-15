#!/usr/bin/env bash
# Runs on nfs-srv as root. A temporary `sync` export /srv/gate on a 1 GB loop file
# behind dm-delay, so a change is visible to other clients for DELAY ms before the
# server can acknowledge it. The lab's own exports are untouched.
# usage: delayed-export.sh init ext4|xfs | up | delay MS | down
set -euo pipefail
IMG=/var/tmp/gate.img MNT=/srv/gate DM=gate
EXPORT=${EXPORT:-10.77.0.0/24:$MNT}
OPTS=rw,sync,no_subtree_check,no_root_squash,fsid=4242
loopdev() { losetup -j $IMG | cut -d: -f1 | head -1; }
# Reads undelayed; writes and flushes delayed by $2 ms.
table() { local n; n=$(blockdev --getsz "$1"); echo "0 $n delay $1 0 0 $1 0 $2 $1 0 $2"; }
teardown() {
  exportfs -u "$EXPORT" 2>/dev/null || true
  if mountpoint -q $MNT; then umount $MNT || { sleep 5; umount $MNT; }; fi
  if dmsetup info $DM &>/dev/null; then dmsetup remove $DM; fi
  local l
  for l in $(losetup -j $IMG | cut -d: -f1); do losetup -d "$l"; done
}
case ${1:?usage} in
  init)
    teardown
    rm -f $IMG
    truncate -s 1G $IMG
    l=$(losetup --direct-io=on -f --show $IMG)
    dmsetup create $DM --table "$(table "$l" 0)"
    case ${2:?ext4|xfs} in
      ext4) mkfs.ext4 -q -F /dev/mapper/$DM ;;
      xfs) mkfs.xfs -q -f /dev/mapper/$DM ;;
      *) echo "unknown filesystem: $2" >&2; exit 2 ;;
    esac
    mkdir -p $MNT
    mount /dev/mapper/$DM $MNT
    chmod 1777 $MNT
    exportfs -o $OPTS "$EXPORT"
    echo "init $2 on $l" ;;
  up) # after a reboot: reassemble with no delay (the journal replays on mount)
    l=$(loopdev)
    [[ -n $l ]] || l=$(losetup --direct-io=on -f --show $IMG)
    dmsetup info $DM &>/dev/null || dmsetup create $DM --table "$(table "$l" 0)"
    mkdir -p $MNT
    mountpoint -q $MNT || mount /dev/mapper/$DM $MNT
    exportfs -o $OPTS "$EXPORT"
    echo up ;;
  delay)
    l=$(loopdev)
    dmsetup suspend $DM
    dmsetup reload $DM --table "$(table "$l" "${2:?MS}")"
    dmsetup resume $DM
    dmsetup table $DM ;;
  down)
    teardown
    rm -f $IMG
    rmdir $MNT 2>/dev/null || true
    echo down ;;
  *) echo "usage: delayed-export.sh init ext4|xfs | up | delay MS | down" >&2; exit 2 ;;
esac
