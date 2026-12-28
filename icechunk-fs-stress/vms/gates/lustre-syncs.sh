#!/usr/bin/env bash
# Lustre: which fsyncs reach the MDT (the `sync` counter in md_stats). A settle must
# show +1; a directory fsync shows +0 on 2.16 and later.
# usage: lustre-syncs.sh [DIR]   (DIR on /mnt/lustre)
set -uo pipefail
# shellcheck source=common.sh
. "$(dirname "$0")/common.sh"
D=${1:-/mnt/lustre/gates/syncs-$(date +%s)}
MDT=${MDT:-lfs-MDT0000}
syncs() {
  local n
  n=$(on "$LUSTRE_SRV" "sudo lctl get_param -n mdt.$MDT.md_stats" | awk '$1 == "sync" { print $2 }')
  echo "${n:-0}"
}
on "$A" "mkdir -p $D && printf x > $D/byA && sync"
on "$B" "ls $D >/dev/null"
sleep 6
measure() {
  local before after
  before=$(syncs)
  on "$2" "python3 -c \"$3\""
  after=$(syncs)
  printf '%-46s MDT syncs +%s\n' "$1" $((after - before))
}
measure "fsync of a fresh file (author)" "$B" "import os;fd=os.open('$D/f1',os.O_CREAT|os.O_WRONLY);os.fsync(fd);os.close(fd)"
measure "fdatasync of a fresh file (author)" "$B" "import os;fd=os.open('$D/f2',os.O_CREAT|os.O_WRONLY);os.fdatasync(fd);os.close(fd)"
measure "fsync of the same file again" "$B" "import os;fd=os.open('$D/f1',os.O_RDONLY);os.fsync(fd);os.close(fd)"
measure "directory fsync" "$B" "import os;fd=os.open('$D',os.O_RDONLY);os.fsync(fd);os.close(fd)"
measure "fsync of another client's file (O_RDONLY)" "$B" "import os;fd=os.open('$D/byA',os.O_RDONLY);os.fsync(fd);os.close(fd)"
measure "settle (create, fsync, unlink)" "$B" "import os,uuid;p='$D/.tmp.settle.'+uuid.uuid4().hex;fd=os.open(p,os.O_CREAT|os.O_EXCL|os.O_WRONLY);os.fsync(fd);os.close(fd);os.unlink(p)"
measure "stat only (baseline)" "$B" "import os;os.stat('$D/byA')"
