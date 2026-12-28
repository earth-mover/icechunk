#!/usr/bin/env bash
# Lustre: a link lost in an MDS crash, seen by another client before the crash.
#   lost     B reads A's new link, the MDS is reset inside the 5 s journal commit.
#            Pass: after recovery B's settle + listing don't show it.
#   control  as lost, but the link gets 10 s to commit. Pass: it's listed.
#   settle   B settles after reading, then the reset. Pass: it's listed (B's settle
#            committed A's link).
# A is cut off before the reset so it can't replay; recovery waits for it to time out.
# usage: lost-link-lustre.sh lost|control|settle [DIR]   (DIR on /mnt/lustre)
set -uo pipefail
# shellcheck source=common.sh
. "$(dirname "$0")/common.sh"
mode=${1:?usage: lost-link-lustre.sh lost|control|settle [DIR]}
D=${2:-/mnt/lustre/gates/$mode-$(date +%s)}
MDT=${MDT:-lfs-MDT0000}

for h in "$A" "$B"; do
  wait_usable "$h" "$(dirname "$D")" || { echo "$h can't write $(dirname "$D")"; exit 1; }
done
say "setup $D"
on "$A" "mkdir -p $D && printf root-v1 > $D/stage && sync"
sleep 8 # stage and its directory committed on the MDT
on "$B" "ls -li $D"

say "A links"
on "$A" "ln $D/stage $D/r && stat -c 'A: r ino=%i nlink=%h' $D/r"
say "B first read"
read_on "$B" "$D/r"
case $mode in
  control) say "wait 10 s for the commit"; sleep 10 ;;
  settle) say "B settles"; settle_on "$B" "$D" ;;
esac
say "cut A off"
cut "$A" "$LUSTRE_SRV"
say "hard reset $LAB-lustre-srv"
"${VIRSH[@]}" reset "$LAB-lustre-srv"

sleep 5
wait_ssh "$LUSTRE_SRV" || { echo "lustre-srv didn't come back"; exit 1; }
say "waiting for recovery (A times out, B reconnects)"
for _ in $(seq 1 200); do
  st=$(on "$LUSTRE_SRV" "sudo lctl get_param -n mdt.$MDT.recovery_status" 2>/dev/null | tr '\n' ' ')
  [[ $st == *"status: COMPLETE"* ]] && break
  sleep 5
done
echo "$st"
sleep 5

say "B second read (no nudge)"
read_on "$B" "$D/r"
say "B settle, list, read"
settle_on "$B" "$D"
list_on "$B" "$D"
read_on "$B" "$D/r"
say "reconnect A"
uncut "$A"
wait_usable "$A" "$(dirname "$D")" || echo "A still can't write $(dirname "$D") after reconnecting"
