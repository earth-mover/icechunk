#!/usr/bin/env bash
# knfsd: a link lost in a server crash, seen by another client before the crash.
# Needs the delayed export (delayed-export.sh init ext4|xfs on nfs-srv): A's `ln` is
# visible for DELAY ms before the server can acknowledge it.
#   lost     B reads A's new link, the server is reset. Pass: after the reboot B's
#            settle + listing don't show it (B's plain reads may still succeed).
#   control  as lost, but A's reply arrives first. Pass: it's listed.
#   settle   B settles after reading, A never gets its reply. Pass: it's listed.
# A is cut off in both directions before the reset; its blocked `ln` is retried after
# `uncut` (a late link).
# usage: lost-link-nfs.sh 4.2|4.1|3 lost|control|settle
set -uo pipefail
# shellcheck source=common.sh
. "$(dirname "$0")/common.sh"
vers=${1:?usage: lost-link-nfs.sh VERS lost|control|settle} mode=${2:?}
DELAY=${DELAY:-3000}
M=/mnt/gate-${vers/./}
D=$M/$mode-$(date +%s)

for h in "$A" "$B"; do
  on "$h" "sudo mkdir -p $M; mountpoint -q $M || sudo mount -t nfs -o vers=$vers,hard,timeo=50 nfs-srv:/srv/gate $M"
done
say "setup $D (NFSv$vers)"
on "$A" "mkdir -p $D && printf root-v1 > $D/stage && sync"
on "$NFS_SRV" "sudo bash ~/delayed-export.sh delay $DELAY" >/dev/null
sleep 2
on "$B" "ls -li $D"

say "A links (reply held ~$DELAY ms)"
on "$A" "rm -f /tmp/gate-ln.out; nohup sh -c 'ln $D/stage $D/r; echo ln-rc=\$? \$(date +%T.%N) > /tmp/gate-ln.out' >/dev/null 2>&1 &"
sleep 0.4
say "B first read"
read_on "$B" "$D/r"
ln_state() { on "$A" 'cat /tmp/gate-ln.out 2>/dev/null || echo pending'; }
case $mode in
  control) # wait for A's reply, so the link is acknowledged before the crash
    for _ in $(seq 1 60); do [[ $(ln_state) != pending ]] && break; sleep 1; done
    say "A's ln: $(ln_state)"; cut "$A" "$NFS_SRV" ;;
  settle) say "A's ln: $(ln_state)"; cut "$A" "$NFS_SRV"; say "B settles"; settle_on "$B" "$D" ;;
  lost) say "A's ln: $(ln_state)"; cut "$A" "$NFS_SRV" ;;
esac
trap 'uncut "$A"' EXIT
boot=$(boot_id "$NFS_SRV")
say "hard reset $LAB-nfs-srv"
"${VIRSH[@]}" reset "$LAB-nfs-srv"

wait_rebooted "$NFS_SRV" "$boot" || { echo "nfs-srv didn't come back"; exit 1; }
on "$NFS_SRV" "sudo bash ~/delayed-export.sh up" | grep -qx up || { echo "the delayed export didn't come back"; exit 1; }
say "B second read (no nudge; waits out the grace period)"
read_on "$B" "$D/r"
say "B settle, list, read"
settle_on "$B" "$D"
list_on "$B" "$D"
read_on "$B" "$D/r"
say "server's own view"
on "$NFS_SRV" "ls -li /srv/gate/$(basename "$D")"
say "reconnect A"
uncut "$A"
