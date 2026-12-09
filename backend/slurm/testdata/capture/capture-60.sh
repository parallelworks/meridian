# Sourced by capture.sh, after capture-21.sh, or alone with capture.sh
# acct|noacct 60: whether memory a node keeps for the system
# (MemSpecLimit) is kept from jobs where memory isn't a resource jobs are
# given (SelectTypeParameters), the cluster's and a partition's own; how
# scontrol shows a partition's nodes, and shows nodes named by a hostlist;
# and a node count above a partition's MaxNodes, as each EnforcePartLimits
# has it. n1 is the cluster's one node that runs; n2 and n3, at an address
# no one answers at, are down, and n9 is FUTURE. Pairs are --test-only's
# (NNa) and real sbatch's (NNb), with why a job sbatch took pends (NNc).
# Its command lines are in commands-60.txt, its jobs in JOBS-60.txt, and
# each cluster in slurm-60a.conf, slurm-60b.conf and slurm-60c.conf.

CMDS=$OUT/commands-60.txt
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
  mkdir -p /tmp/sub6$n; chown alice:alice /tmp/sub6$n
  local opts="--parsable --no-requeue --export=ALL --job-name=meridian-q$n-1 --output=/tmp/sub6$n/out --chdir=/tmp/sub6$n --partition=$part --time=2$extra"
  cap ${n}a-test-only "SLURM_TIME_FORMAT=%s sbatch --test-only $opts" "$SLEEP"
  cap ${n}b-sbatch "sbatch $opts" "$SLEEP"
  id=$(jid ${n}b-sbatch)
  if [ -n "$id" ]; then
    sleep 6
    cap ${n}c-squeue "squeue --noheader --states=all --jobs=$id --format='%i|%T|%r'"
    scancel "$id"
    echo "$n=$id$extra on $part" >> $OUT/JOBS-60.txt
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
: > $OUT/JOBS-60.txt

# conf60 select enforce: n1 keeps 200 of its 1000 megabytes for the
# system; n2, n3 and n9 beside it; the partitions multi, of them all, of
# one node a job at most, and every, of ALL.
conf60() {
  sed -i "s/^NodeName=n1 CPUs=2 RealMemory=1000 State=UNKNOWN\$/NodeName=n1 CPUs=2 RealMemory=1000 MemSpecLimit=200 State=UNKNOWN\nNodeName=n[2-3] NodeAddr=192.0.2.1 CPUs=2 RealMemory=1000 State=UNKNOWN\nNodeName=n9 CPUs=2 RealMemory=1000 State=FUTURE/; s/^SelectTypeParameters=CR_CPU\$/SelectTypeParameters=$SELECT/; s/^EnforcePartLimits=NO\$/EnforcePartLimits=$ENFORCE/" /etc/slurm/slurm.conf
  echo 'PartitionName=multi Nodes=n[1-3],n9 MaxNodes=1 MaxTime=UNLIMITED State=UP' >> /etc/slurm/slurm.conf
  echo 'PartitionName=every Nodes=ALL MaxTime=UNLIMITED State=UP' >> /etc/slurm/slurm.conf
  [ -n "${PART_SELECT:-}" ] && echo "PartitionName=own Nodes=n1 MaxTime=UNLIMITED SelectTypeParameters=$PART_SELECT State=UP" >> /etc/slurm/slurm.conf
  return 0
}

# ---- a: memory isn't a resource jobs are given; partitions' limits not enforced
SELECT=CR_CPU ENFORCE=NO
restart conf60 || { note "60: the cluster of CR_CPU didn't start"; tail -n 30 /var/log/slurm/*.log >&2; exit 1; }
cp /etc/slurm/slurm.conf $OUT/slurm-60a.conf
cap 60-scontrol-show-config 'scontrol show config'
cap 61-scontrol-show-partition 'scontrol --all --oneliner show partition'
cap 62-scontrol-show-node-hostlist "scontrol --all --oneliner show node 'n[1-3],n9'"
cap 62b-scontrol-show-node-one 'scontrol --all --oneliner show node n1'
cap 62c-scontrol-show-node-range "scontrol --all --oneliner show node 'n[2-3]'"
cap 62d-scontrol-show-node-nosuch 'scontrol --all --oneliner show node nosuch'
cap 62e-scontrol-show-node-some-nosuch "scontrol --all --oneliner show node 'n1,nosuch'"
cap 62f-scontrol-show-node-future 'scontrol --all --oneliner show node n9'
pair 63 ' --mem=950M'
pair 64 ' --nodes=2' multi

# ---- b: memory is, but in a partition of its own that says it isn't; ANY
SELECT=CR_Core_Memory ENFORCE=ANY PART_SELECT=CR_Core
restart conf60 || { note "60: the cluster of CR_Core_Memory didn't start"; tail -n 30 /var/log/slurm/*.log >&2; exit 1; }
cp /etc/slurm/slurm.conf $OUT/slurm-60b.conf
cap 65-scontrol-show-config 'scontrol show config'
cap 66-scontrol-show-partition 'scontrol --all --oneliner show partition'
pair 67 ' --mem=950M'
pair 68 ' --mem=750M'
pair 69 ' --mem=950M' own
pair 70 ' --nodes=2' multi

# ---- c: memory is, with CPUs; ALL ------------------------------------------------
SELECT=CR_CPU_Memory ENFORCE=ALL PART_SELECT=
restart conf60 || { note "60: the cluster of CR_CPU_Memory didn't start"; tail -n 30 /var/log/slurm/*.log >&2; exit 1; }
cp /etc/slurm/slurm.conf $OUT/slurm-60c.conf
cap 71-scontrol-show-config 'scontrol show config'
pair 72 ' --mem=950M'
pair 73 ' --nodes=2' multi
cancel_all
