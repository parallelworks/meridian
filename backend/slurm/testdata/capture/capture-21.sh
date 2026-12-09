# Sourced by capture.sh, after capture-17.sh, or alone with capture.sh
# acct|noacct 21: which of sbatch --test-only's refusals real sbatch
# refuses too, of the same job. Each case is a pair, --test-only's and
# real sbatch's, and, for a job real sbatch takes, why it pends: of a
# node drained, down, or in a reservation, plain or MAINT; of a constraint
# that only a drained node has; and of what no node has, or the user may
# not use. Then the cluster is set up again to enforce partitions' limits,
# and QoS where it keeps accounting; and again with memory and a core kept
# for the system (MemSpecLimit, CoreSpecCount), with what scontrol shows of
# the node. Its command lines are in commands-21.txt, its jobs in
# JOBS-21.txt, and each cluster in slurm-21a.conf, slurm-21b.conf and
# slurm-21c.conf.

CMDS=$OUT/commands-21.txt
: > $CMDS
cap() { # cap NN-name 'command' [stdin-text], as capture.sh's
  local id=$1 cmd=$2
  if [ $# -ge 3 ]; then
    printf '%s' "$3" > $OUT/$id.stdin
    printf '%s  [as alice, stdin = %s.stdin]\n    %s\n' "$id" "$id" "$cmd" >> $CMDS
    su -s /bin/sh alice -c "$cmd" < $OUT/$id.stdin > $OUT/$id.stdout 2> $OUT/$id.stderr
  else
    printf '%s  [as alice]\n    %s\n' "$id" "$cmd" >> $CMDS
    su -s /bin/sh alice -c "$cmd" < /dev/null > $OUT/$id.stdout 2> $OUT/$id.stderr
  fi
  echo $? > $OUT/$id.exit
  log "cap $id exit=$(cat $OUT/$id.exit) out=$(head -c 200 $OUT/$id.stdout | tr '\n' ' ') err=$(head -c 300 $OUT/$id.stderr | tr '\n' ' ')"
}
# pair NN 'extra' [partition] [time]: --test-only (NNa), then real sbatch
# (NNb) of the same job, and, where it took it, why it pends (NNc), which
# is then cancelled.
pair() {
  local n=$1 extra=$2 part=${3:-debug} time=${4:-2} id
  mkdir -p /tmp/sub2$n; chown alice:alice /tmp/sub2$n
  local opts="--parsable --no-requeue --export=ALL --job-name=meridian-p$n-1 --output=/tmp/sub2$n/out --chdir=/tmp/sub2$n --partition=$part --time=$time --nodes=1$extra"
  cap ${n}a-test-only "SLURM_TIME_FORMAT=%s sbatch --test-only $opts" "$SLEEP"
  cap ${n}b-sbatch "sbatch $opts" "$SLEEP"
  id=$(jid ${n}b-sbatch)
  if [ -n "$id" ]; then
    sleep 6
    cap ${n}c-squeue "squeue --noheader --states=all --jobs=$id --format='%i|%T|%r'"
    scancel "$id"
    echo "$n=$id$extra on $part, $time minutes" >> $OUT/JOBS-21.txt
  fi
}
cancel_all() {
  scancel -u alice
  for i in $(seq 60); do
    [ -z "$(squeue -h -u alice -t PENDING,RUNNING,COMPLETING -o %i 2>/dev/null)" ] && break
    sleep 1
  done
}
resume() {
  scontrol update NodeName=n1 State=RESUME
  for i in $(seq 60); do
    [ "$(sinfo -h -p debug -n n1 -o %t)" = idle ] && return
    sleep 1
  done
  note "21: n1 isn't idle a minute after it was resumed"
}
restart() { # restart hook: the cluster set up again, with the hook's changes
  cancel_all
  stop_slurm
  if [ "$CGMODE" = cgroup ]; then
    find /sys/fs/cgroup/slurmd -mindepth 1 -depth -type d -exec rmdir {} \; 2>/dev/null
    for c in $(cat /sys/fs/cgroup/slurmd/cgroup.subtree_control); do
      echo "-$c" > /sys/fs/cgroup/slurmd/cgroup.subtree_control
    done
  fi
  CONF_HOOK=$1
  start_slurm $CGMODE
}
: > $OUT/JOBS-21.txt

# ---- a: n1 has two GPUs, of the type tesla, and the feature ib --------------
for i in 0 1; do [ -e /dev/fakegpu$i ] || mknod /dev/fakegpu$i c 1 3; done
echo 'NodeName=n1 Name=gpu Type=tesla File=/dev/fakegpu[0-1]' > /etc/slurm/gres.conf
conf21a() {
  sed -i 's/^NodeName=n1 CPUs=2 RealMemory=1000 State=UNKNOWN$/GresTypes=gpu\nNodeName=n1 CPUs=2 RealMemory=1000 Gres=gpu:tesla:2 Features=ib State=UNKNOWN/' /etc/slurm/slurm.conf
}
restart conf21a || { note "21: the cluster with a feature didn't start"; tail -n 30 /var/log/slurm/*.log >&2; exit 1; }
cp /etc/slurm/slurm.conf $OUT/slurm-21a.conf
if [ "$ACCT" = acct ]; then
  sacctmgr -i add account other Cluster=fixture Description=other Organization=fixture >&2
fi

scontrol update NodeName=n1 State=DRAIN Reason=capture
cap 21-scontrol-show-node-drained 'scontrol --all --oneliner show node'
pair 22 ''
pair 23 ' --constraint=ib'
resume
scontrol update NodeName=n1 State=DOWN Reason=capture
pair 24 ''
resume
scontrol create ReservationName=plain StartTime=now Duration=10 Nodes=n1 Users=root >&2
pair 25 ''
scontrol delete ReservationName=plain >&2
scontrol create ReservationName=maint StartTime=now Duration=10 Nodes=n1 Users=root Flags=MAINT >&2
pair 26 ''
scontrol delete ReservationName=maint >&2
cancel_all
pair 27 ' --constraint=nosuch'
pair 28 ' --gres=gpu:nosuch:1'
pair 29 ' --mem=999999'
pair 30 ' --ntasks-per-node=1 --cpus-per-task=3'
pair 31 ' --gres=gpu:3'
pair 32 ' --account=nosuch'
if [ "$ACCT" = acct ]; then
  pair 33 ' --account=other'
fi
pair 34 ' --qos=nosuch'
pair 35 '' debug 20
cap 36-scontrol-show-node 'scontrol --all --oneliner show node'
cap 36b-scontrol-show-node-not-all 'scontrol --oneliner show node'

# ---- b: partitions' limits enforced, and QoS with accounting -----------------
conf21b() {
  conf21a
  sed -i 's/^EnforcePartLimits=NO$/EnforcePartLimits=ALL/; s/^AccountingStorageEnforce=associations$/AccountingStorageEnforce=associations,limits,qos/' /etc/slurm/slurm.conf
}
restart conf21b || { note "21: the cluster that enforces limits didn't start"; tail -n 30 /var/log/slurm/*.log >&2; exit 1; }
cp /etc/slurm/slurm.conf $OUT/slurm-21b.conf
pair 40 '' debug 20
pair 41 ' --qos=nosuch'
pair 43 ' --nodes=5'

# ---- c: memory and a core kept for the system -----------------------------------
conf21c() {
  conf21a
  sed -i 's/^NodeName=n1 CPUs=2 RealMemory=1000 Gres=gpu:tesla:2 Features=ib State=UNKNOWN$/NodeName=n1 CPUs=2 RealMemory=1000 MemSpecLimit=200 CoreSpecCount=1 Gres=gpu:tesla:2 Features=ib State=UNKNOWN/; s/^SelectTypeParameters=CR_CPU$/SelectTypeParameters=CR_CPU_Memory/' /etc/slurm/slurm.conf
}
if restart conf21c; then
  cp /etc/slurm/slurm.conf $OUT/slurm-21c.conf
  cap 50-scontrol-show-node-spec 'scontrol --all --oneliner show node'
  cap 51-sinfo-nodes-spec "sinfo --noheader --Node --partition=debug --format='%N|%c|%m|%G'"
  pair 52 ' --mem=900M'
  pair 53 ' --mem=700M'
  pair 54 ' --ntasks-per-node=1 --cpus-per-task=2'
else
  note "21: the cluster with MemSpecLimit and CoreSpecCount didn't start"
  tail -n 30 /var/log/slurm/*.log >&2
fi
cancel_all
