# Sourced by capture.sh, after capture-60.sh, or alone with capture.sh
# acct|noacct 75: whether a partition's own SelectTypeParameters counts
# where the cluster's isn't of cores or sockets, of memory n1 keeps for
# the system (MemSpecLimit), 200 of its 1000 megabytes: a cluster of
# CR_CPU with a partition of CR_Core_Memory, one of CR_CPU_Memory with a
# partition of CR_Core, and one of CR_Core, with a flag beside it, and a
# partition of CR_Core_Memory. Pairs are --test-only's (NNa) and real
# sbatch's (NNb), with why a job sbatch took pends (NNc). Its command
# lines are in commands-75.txt, its jobs in JOBS-75.txt, and each cluster
# in slurm-75a.conf, slurm-75b.conf and slurm-75c.conf.

CMDS=$OUT/commands-75.txt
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
# pair NN 'extra' [partition]: --test-only (NNa), then real sbatch (NNb)
# of the same job, and, where it took it, why it pends (NNc).
pair() {
  local n=$1 extra=$2 part=${3:-debug} id
  mkdir -p /tmp/sub7$n; chown alice:alice /tmp/sub7$n
  local opts="--parsable --no-requeue --export=ALL --job-name=meridian-r$n-1 --output=/tmp/sub7$n/out --chdir=/tmp/sub7$n --partition=$part --time=2$extra"
  cap ${n}a-test-only "SLURM_TIME_FORMAT=%s sbatch --test-only $opts" "$SLEEP"
  cap ${n}b-sbatch "sbatch $opts" "$SLEEP"
  id=$(jid ${n}b-sbatch)
  if [ -n "$id" ]; then
    sleep 6
    cap ${n}c-squeue "squeue --noheader --states=all --jobs=$id --format='%i|%T|%r'"
    scancel "$id"
    echo "$n=$id$extra on $part" >> $OUT/JOBS-75.txt
  fi
}
cancel_all() {
  scancel -u alice
  for i in $(seq 60); do
    [ -z "$(squeue -h -u alice -t PENDING,RUNNING,COMPLETING -o %i 2>/dev/null)" ] && break
    sleep 1
  done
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
: > $OUT/JOBS-75.txt

# conf75: n1 keeps 200 megabytes for the system; the cluster's
# SelectTypeParameters are $SELECT, and the partition own's $PART_SELECT.
conf75() {
  sed -i "s/^NodeName=n1 CPUs=2 RealMemory=1000 State=UNKNOWN\$/NodeName=n1 CPUs=2 RealMemory=1000 MemSpecLimit=200 State=UNKNOWN/; s/^SelectTypeParameters=CR_CPU\$/SelectTypeParameters=$SELECT/" /etc/slurm/slurm.conf
  echo "PartitionName=own Nodes=n1 MaxTime=UNLIMITED SelectTypeParameters=$PART_SELECT State=UP" >> /etc/slurm/slurm.conf
}

# ---- a: CR_CPU, and a partition of CR_Core_Memory -----------------------------
SELECT=CR_CPU PART_SELECT=CR_Core_Memory
restart conf75 || { note "75: the cluster of CR_CPU didn't start"; tail -n 30 /var/log/slurm/*.log >&2; exit 1; }
cp /etc/slurm/slurm.conf $OUT/slurm-75a.conf
cap 75-scontrol-show-config 'scontrol show config'
cap 76-scontrol-show-partition 'scontrol --all --oneliner show partition'
pair 77 ' --mem=950M' own

# ---- b: CR_CPU_Memory, and a partition of CR_Core -----------------------------
SELECT=CR_CPU_Memory PART_SELECT=CR_Core
restart conf75 || { note "75: the cluster of CR_CPU_Memory didn't start"; tail -n 30 /var/log/slurm/*.log >&2; exit 1; }
cp /etc/slurm/slurm.conf $OUT/slurm-75b.conf
cap 78-scontrol-show-partition 'scontrol --all --oneliner show partition'
pair 79 ' --mem=950M' own

# ---- c: CR_Core and a flag, and a partition of CR_Core_Memory ---------------------
SELECT=CR_Core,CR_ONE_TASK_PER_CORE PART_SELECT=CR_Core_Memory
restart conf75 || { note "75: the cluster of CR_Core didn't start"; tail -n 30 /var/log/slurm/*.log >&2; exit 1; }
cp /etc/slurm/slurm.conf $OUT/slurm-75c.conf
cap 80-scontrol-show-config 'scontrol show config'
pair 81 ' --mem=950M' own
pair 82 ' --mem=750M' own
pair 83 ' --mem=950M'
cancel_all
