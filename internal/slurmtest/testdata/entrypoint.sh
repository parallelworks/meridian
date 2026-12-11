#!/bin/bash
# The main process of the cluster's container, as root, which make
# test-slurm runs from the repository it mounts there, at /meridian, so
# that a change to it needs no new image: it sets up a one-node Slurm cluster,
# n1, as backend/slurm/testdata/capture/capture.sh does, and keeps it up
# for the tests that make test-slurm runs in the container, as the user
# alice, with an sshd that alice alone can log in to, at port 2222 of the
# loopback interface, as the login node of a member with a host is
# reached. Once the cluster runs jobs, it writes /run/meridian-slurm/ready;
# where it can't set it up, it says why, writes
# /run/meridian-slurm/failed, and exits.
#
# TEST_UID and TEST_GID are alice's uid and gid: those of the user who
# built the tests' binaries, which meridian runs only where they are the
# user's or root's. With ACCOUNTING=1 the cluster keeps accounting, with
# slurmdbd and MariaDB, and enforces it: alice may use the account tests,
# and not other.
set -u

STATUS=/run/meridian-slurm
mkdir -p $STATUS /var/log/slurm
log() { echo "meridian-slurm: $*" >&2; }
fail() {
  log "$*"
  echo "$*" > $STATUS/failed
  exit 1
}

case "${TEST_UID:-}:${TEST_GID:-}" in
  *[!0-9:]* | :* | *:) fail "TEST_UID and TEST_GID must be numbers, not '${TEST_UID:-}' and '${TEST_GID:-}'" ;;
esac
[ "$TEST_UID" -ne 0 ] || fail "alice can't be root"
case "${ACCOUNTING:-0}" in
  0 | 1) ACCOUNTING=${ACCOUNTING:-0} ;;
  *) fail "ACCOUNTING must be 0 or 1, not '$ACCOUNTING'" ;;
esac

# ---- alice ------------------------------------------------------------
# The tests take the node down and back, and change a job's time limit,
# through sudo, which lets alice run scontrol, as root. That is a
# convenience of a throwaway container, not a boundary: scontrol as root
# can write a file anywhere, and set what Slurm runs as root, so alice can
# become root, as whoever can run this container already is.
group=$(getent group "$TEST_GID" | cut -d: -f1)
if [ -z "$group" ]; then
  groupadd -g "$TEST_GID" alice || fail "can't add the group $TEST_GID"
  group=alice
fi
useradd -u "$TEST_UID" -g "$group" -m -s /bin/bash alice || fail "can't add alice as $TEST_UID"
echo 'alice ALL=(root) NOPASSWD: /usr/bin/scontrol' > /etc/sudoers.d/alice
chmod 440 /etc/sudoers.d/alice

# ---- munge ------------------------------------------------------------
# Each container makes its own key: the image has none (Dockerfile).
mungekey --create --force || fail "can't make munge's key"
chown munge:munge /etc/munge/munge.key
chmod 400 /etc/munge/munge.key
mkdir -p /run/munge /var/log/munge /var/lib/munge
chown munge:munge /run/munge /var/log/munge /var/lib/munge
runuser -u munge -- /usr/sbin/munged || fail "munged didn't start"
for _ in $(seq 20); do munge -n | unmunge > /dev/null 2>&1 && break; sleep 0.5; done
munge -n | unmunge > /dev/null || fail "munge doesn't work"

# ---- cgroups ----------------------------------------------------------
# Slurm keeps each job in a cgroup of its own, whose memory it limits to
# what the job asked for, which the out-of-memory test needs: so the
# cgroup v2 tree of the container's own namespace (--cgroupns=private)
# must be writable (--privileged), with the memory controller. Each
# process moves to a leaf, init, since a cgroup whose controllers its
# children share can't hold one; slurmd gets one of its own below.
# Where that can't be done, the cluster isn't set up without cgroups:
# the tests would pass without checking what they say.
[ "$(stat -fc %T /sys/fs/cgroup)" = cgroup2fs ] || fail "/sys/fs/cgroup isn't cgroup v2, which Slurm's cgroup plugins need here"
[ -w /sys/fs/cgroup/cgroup.subtree_control ] ||
  fail "/sys/fs/cgroup isn't writable: run the container with --privileged --cgroupns=private"
grep -qw memory /sys/fs/cgroup/cgroup.controllers || fail "the container's cgroup has no memory controller"
mkdir -p /sys/fs/cgroup/init /sys/fs/cgroup/slurmd /sys/fs/cgroup/system.slice || fail "can't make cgroups"
# A process docker exec starts joins the root of the namespace, which
# then can't give its children controllers (EBUSY), and make test-slurm
# asks whether the cluster is ready with docker exec as it starts. So the
# processes are moved, and the controllers enabled, again until the
# memory controller is, for at most ten seconds.
for _ in $(seq 50); do
  while read -r p; do echo "$p" > /sys/fs/cgroup/init/cgroup.procs 2> /dev/null; done < /sys/fs/cgroup/cgroup.procs
  for c in $(cat /sys/fs/cgroup/cgroup.controllers); do
    grep -qw "$c" /sys/fs/cgroup/cgroup.subtree_control || echo "+$c" > /sys/fs/cgroup/cgroup.subtree_control 2> /dev/null
  done
  grep -qw memory /sys/fs/cgroup/cgroup.subtree_control && break
  sleep 0.2
done
for c in $(cat /sys/fs/cgroup/cgroup.controllers); do
  grep -qw "$c" /sys/fs/cgroup/cgroup.subtree_control || log "can't enable the $c controller"
done
grep -qw memory /sys/fs/cgroup/cgroup.subtree_control || fail "can't enable the memory controller for Slurm's cgroups"
# Jobs' cgroups are made under system.slice, whose children get the
# controllers, which Slurm doesn't enable there itself where it ignores
# systemd: without them, a job's memory isn't limited.
for c in cpuset cpu memory pids; do
  echo "+$c" > /sys/fs/cgroup/system.slice/cgroup.subtree_control || fail "can't enable the $c controller for jobs' cgroups"
done
# Nor may they swap: a
# machine with swap, as a hosted runner has, would otherwise page out a
# job that goes past its memory rather than kill what does. Slurm's own
# ConstrainSwapSpace can't do it here, since 23.11 looks for swap's
# files in the root of the cgroup namespace, which never has them.
echo 0 > /sys/fs/cgroup/system.slice/memory.swap.max || fail "can't keep jobs from swapping: the kernel doesn't account swap in cgroups"

# ---- slurm.conf -------------------------------------------------------
# The node offers two CPUs, and less memory than the machine has, which
# slurmd refuses to start with more of.
mem=$(awk '/^MemTotal:/ { print int($2 / 1024) }' /proc/meminfo)
real=$((mem - 1024 > mem / 2 ? mem - 1024 : mem / 2))
mkdir -p /etc/slurm /var/spool/slurmctld /var/spool/slurmd
if [ "$ACCOUNTING" = 1 ]; then
  accounting='AccountingStorageType=accounting_storage/slurmdbd
AccountingStorageHost=n1
AccountingStorageEnforce=associations'
else
  accounting='AccountingStorageType=accounting_storage/none'
fi
# EnforcePartLimits=NO queues a job whose time limit its partition
# doesn't allow, which then pends for PartitionTimeLimit, as the
# pending-forever test needs; short is that partition. MinJobAge keeps a
# job that ended listed for 30 seconds, KillWait gives one a cancel or
# a time limit signals 5 seconds before it is killed, and
# ReturnToService=2 has a node that was down take jobs again once it is
# resumed. Memory is allocated, as CPUs are, so that task/cgroup limits a
# job to what it asked for, and a job that asks for none gets 1 GiB for
# each CPU. Without accounting, 23.11 starts a job only from its backfill
# loop (backend/slurm/testdata/README.md's InvalidAccount), which runs
# every 5 seconds rather than 30.
cat > /etc/slurm/slurm.conf << EOF
ClusterName=meridian
SlurmctldHost=n1
SlurmUser=root
SlurmdUser=root
AuthType=auth/munge
StateSaveLocation=/var/spool/slurmctld
SlurmdSpoolDir=/var/spool/slurmd
SlurmctldPidFile=/run/slurmctld.pid
SlurmdPidFile=/run/slurmd.pid
SlurmctldLogFile=/var/log/slurm/slurmctld.log
SlurmdLogFile=/var/log/slurm/slurmd.log
SchedulerType=sched/backfill
SchedulerParameters=bf_interval=5
SelectType=select/cons_tres
SelectTypeParameters=CR_CPU_Memory
DefMemPerCPU=1024
ProctrackType=proctrack/cgroup
TaskPlugin=task/cgroup
JobAcctGatherType=jobacct_gather/none
$accounting
EnforcePartLimits=NO
MinJobAge=30
KillWait=5
ReturnToService=2
NodeName=n1 CPUs=2 RealMemory=$real State=UNKNOWN
PartitionName=debug Nodes=n1 Default=YES MaxTime=00:30:00 State=UP
PartitionName=short Nodes=n1 MaxTime=00:01:00 State=UP
EOF
cat > /etc/slurm/cgroup.conf << EOF
CgroupPlugin=cgroup/v2
IgnoreSystemd=yes
ConstrainRAMSpace=yes
EOF

# ---- accounting -------------------------------------------------------
if [ "$ACCOUNTING" = 1 ]; then
  mkdir -p /run/mysqld
  chown mysql:mysql /run/mysqld
  (mysqld_safe --user=mysql --skip-syslog > /var/log/slurm/mysqld.log 2>&1 &)
  for _ in $(seq 60); do mysqladmin ping > /dev/null 2>&1 && break; sleep 1; done
  password=$(head -c 24 /dev/urandom | base64 | tr -dc A-Za-z0-9)
  mysql -e "CREATE DATABASE slurm_acct_db; CREATE USER 'slurm'@'localhost' IDENTIFIED BY '$password'; GRANT ALL ON slurm_acct_db.* TO 'slurm'@'localhost';" ||
    fail "can't set MariaDB up for slurmdbd"
  cat > /etc/slurm/slurmdbd.conf << EOF
AuthType=auth/munge
DbdHost=localhost
SlurmUser=root
LogFile=/var/log/slurm/slurmdbd.log
PidFile=/run/slurmdbd.pid
StorageType=accounting_storage/mysql
StorageHost=localhost
StorageUser=slurm
StoragePass=$password
StorageLoc=slurm_acct_db
EOF
  chmod 600 /etc/slurm/slurmdbd.conf
  slurmdbd || fail "slurmdbd didn't start"
  for _ in $(seq 60); do sacctmgr -n list cluster > /dev/null 2>&1 && break; sleep 1; done
  sacctmgr -i add cluster meridian > /dev/null &&
    sacctmgr -i add account tests Cluster=meridian Description=tests Organization=meridian > /dev/null &&
    sacctmgr -i add user alice Account=tests > /dev/null &&
    sacctmgr -i add account other Cluster=meridian Description=other Organization=meridian > /dev/null ||
    fail "can't add the cluster, its accounts and alice to accounting"
fi

# ---- sshd -------------------------------------------------------------
# The login node a test reaches over SSH, as a member with a host has
# Meridian reach one: sshd as root, at port 2222 of the loopback
# interface, with a host key of the container's own (the image has none),
# which only alice may log in to, with a key she authorizes, never a
# password. It forwards Unix sockets, which a relay's coordinator needs,
# as sshd does by default; AllowTcpForwarding no would refuse that too,
# as OpenSSH holds a socket forwarded from the host to what it holds a
# port to. Without PAM, sshd refuses an account whose password is
# locked, as useradd leaves alice's: '*' is no password, and no lock.
# meridian host keeps a login node's own state by its machine ID, which
# the image leaves empty, as Docker's images do: each container makes its
# own.
od -An -tx1 -N16 /dev/urandom | tr -d ' \n' > /etc/machine-id || fail "can't give the container a machine ID"
ssh-keygen -q -t ecdsa -b 256 -N '' -f /etc/ssh/ssh_host_ecdsa_key || fail "can't make sshd's host key"
usermod -p '*' alice || fail "can't let alice log in with a key"
mkdir -p /run/sshd
chmod 755 /run/sshd
cat > /etc/ssh/meridian_sshd_config << EOF
Port 2222
ListenAddress 127.0.0.1
HostKey /etc/ssh/ssh_host_ecdsa_key
PidFile /run/sshd-meridian.pid
AllowUsers alice
PermitRootLogin no
AuthenticationMethods publickey
PubkeyAuthentication yes
PasswordAuthentication no
KbdInteractiveAuthentication no
UsePAM no
AllowStreamLocalForwarding yes
AllowAgentForwarding no
X11Forwarding no
PermitTTY no
EOF
/usr/sbin/sshd -f /etc/ssh/meridian_sshd_config -E /var/log/slurm/sshd.log || fail "sshd didn't start"

# ---- slurmctld and slurmd ---------------------------------------------
slurmctld || fail "slurmctld didn't start"
sh -c 'echo $$ > /sys/fs/cgroup/slurmd/cgroup.procs && exec slurmd' || fail "slurmd didn't start"
state=
for _ in $(seq 60); do
  state=$(sinfo -h -p debug -n n1 -o %t 2> /dev/null)
  [ "$state" = idle ] && break
  sleep 1
done
[ "$state" = idle ] || fail "the node is ${state:-unknown}, not idle"
# A step as root, which must start, in a cgroup of the job's.
out=$(timeout 90 srun -p debug -N1 -n1 -t 1 cat /proc/self/cgroup 2>&1) || fail "a job doesn't run: $out"
case "$out" in
  *job_*) ;;
  *) fail "a job's step isn't in a cgroup of the job's: $out" ;;
esac
log "the cluster runs jobs, with accounting ${ACCOUNTING}: $out"
touch $STATUS/ready
exec sleep infinity
