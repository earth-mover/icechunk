# Sourced by the gate scripts. Override with environment variables.
LAB=${LAB:-ic-fs-stress}
SUBNET=${SUBNET:-10.77.0}
A=${A:-$SUBNET.21}   # writer
B=${B:-$SUBNET.22}   # observer
LUSTRE_SRV=${LUSTRE_SRV:-$SUBNET.11}
NFS_SRV=${NFS_SRV:-$SUBNET.13}
# shellcheck disable=SC2034 # used by the scripts that source this
VIRSH=(virsh -c qemu:///system)

# One master connection per host: the timed steps must not pay for a new handshake.
CONTROL_DIR=${CONTROL_DIR:-${XDG_RUNTIME_DIR:-/tmp}/fs-stress-gates}
mkdir -p "$CONTROL_DIR"
SSH=(ssh -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -o LogLevel=ERROR
  -o ConnectTimeout=5 -o BatchMode=yes -o ControlMaster=auto
  -o "ControlPath=$CONTROL_DIR/%h" -o ControlPersist=15m)
on() { local h=$1; shift; "${SSH[@]}" rocky@"$h" "$@"; }
ts() { date +%H:%M:%S.%3N; }
say() { echo "[$(ts)] $*"; }

# Read a file: inode and bytes, or the error.
PY_READ='import os,sys
try:
    fd=os.open(sys.argv[1],os.O_RDONLY); st=os.fstat(fd); b=os.read(fd,4096); os.close(fd)
    print("read ok ino=%d bytes=%r" % (st.st_ino,b))
except OSError as e: print("read err", e)'
# Settle a directory: create, fsync, unlink a temporary file in it.
PY_SETTLE='import os,sys,uuid
p=os.path.join(sys.argv[1],".tmp.settle."+uuid.uuid4().hex)
fd=os.open(p,os.O_CREAT|os.O_EXCL|os.O_WRONLY,0o644); os.fsync(fd); os.close(fd); os.unlink(p)
print("settle ok")'
# List a directory with inode numbers.
PY_LIST='import os,sys
print("listing:", sorted((e.name,e.inode()) for e in os.scandir(sys.argv[1])))'

read_on() { on "$1" "timeout ${3:-200} python3 -c '$PY_READ' $2"; }
settle_on() { on "$1" "timeout ${3:-200} python3 -c '$PY_SETTLE' $2"; }
list_on() { on "$1" "timeout ${3:-60} python3 -c '$PY_LIST' $2"; }

# Cut host $1 off from server $2 in both directions, so it neither sends a retry nor
# receives a reply; undo with uncut.
cut() {
  on "$1" "sudo nft add table inet gates; sudo nft 'add chain inet gates out { type filter hook output priority 0; }'; sudo nft 'add chain inet gates in { type filter hook input priority 0; }'; sudo nft add rule inet gates out ip daddr $2 drop; sudo nft add rule inet gates in ip saddr $2 drop"
}
uncut() { on "$1" "sudo nft delete table inet gates 2>/dev/null || true"; }

wait_ssh() { local _; for _ in $(seq 1 120); do on "$1" true 2>/dev/null && return 0; sleep 3; done; return 1; }
boot_id() { on "$1" cat /proc/sys/kernel/random/boot_id 2>/dev/null; }
# wait_rebooted HOST BOOT_ID: until HOST answers with another boot id (up to 6 min).
# Drops the shared connection first: it can outlive the reset and answer for the old boot.
wait_rebooted() {
  local _ id
  for _ in $(seq 1 120); do
    "${SSH[@]}" -O exit rocky@"$1" 2>/dev/null
    id=$(boot_id "$1") && [[ -n $id && $id != "$2" ]] && return 0
    sleep 3
  done
  return 1
}
# wait_usable HOST DIR: until HOST can create and remove a file in DIR (up to 2 min).
# A Lustre client returns EIO for a while after an eviction.
wait_usable() {
  local _
  for _ in $(seq 1 60); do
    on "$1" "mkdir -p $2 && touch $2/.probe && rm -f $2/.probe" 2>/dev/null && return 0
    sleep 2
  done
  return 1
}
