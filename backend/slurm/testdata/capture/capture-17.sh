# Sourced by capture.sh, after its own captures, or in their place with
# capture.sh acct|noacct 17: what placement asks of Slurm, captured later
# than the rest. sbatch's options, as getopt_long reads them; --test-only,
# the estimate of when a job would start, as Submit would give it, and its
# refusals; a repeated option; and sinfo's nodes. Its command lines are in
# commands-17.txt, and the cluster, which it sets up again with two GPUs
# and two partitions that cap a node, in slurm-17.conf and gres-17.conf.

# cap is capture.sh's, but for the file it writes the command lines to.
CMDS=$OUT/commands-17.txt
: > $CMDS
cap() { # cap NN-name 'command' [stdin-text]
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

# conf17 is write_conf's hook (CONF_HOOK): n1 has two GPUs, of the type
# tesla, and two partitions cap a node, capped its CPUs and its memory,
# and percpu the memory of each CPU.
conf17() {
  sed -i 's/^NodeName=n1 CPUs=2 RealMemory=1000 State=UNKNOWN$/GresTypes=gpu\nNodeName=n1 CPUs=2 RealMemory=1000 Gres=gpu:tesla:2 State=UNKNOWN/' /etc/slurm/slurm.conf
  echo 'PartitionName=capped Nodes=n1 MaxTime=UNLIMITED MaxCPUsPerNode=1 MaxMemPerNode=500 State=UP' >> /etc/slurm/slurm.conf
  echo 'PartitionName=percpu Nodes=n1 MaxTime=UNLIMITED MaxMemPerCPU=300 State=UP' >> /etc/slurm/slurm.conf
}

# None of the earlier captures' jobs is left to hold the node.
scancel -u alice
for i in $(seq 60); do
  [ -z "$(squeue -h -u alice -t PENDING,RUNNING,COMPLETING -o %i 2>/dev/null)" ] && break
  sleep 1
done

stop_slurm
if [ "$CGMODE" = cgroup ]; then
  # 24.11's slurmd leaves cgroups of its own in its cgroup, whose
  # controllers it enabled, which keeps a process out of it.
  find /sys/fs/cgroup/slurmd -mindepth 1 -depth -type d -exec rmdir {} \; 2>/dev/null
  for c in $(cat /sys/fs/cgroup/slurmd/cgroup.subtree_control); do
    echo "-$c" > /sys/fs/cgroup/slurmd/cgroup.subtree_control
  done
fi
for i in 0 1; do [ -e /dev/fakegpu$i ] || mknod /dev/fakegpu$i c 1 3; done
echo 'NodeName=n1 Name=gpu Type=tesla File=/dev/fakegpu[0-1]' > /etc/slurm/gres.conf
CONF_HOOK=conf17
start_slurm $CGMODE || { note "17: the cluster with GPUs didn't start"; tail -n 30 /var/log/slurm/*.log >&2; exit 1; }
cp /etc/slurm/slurm.conf $OUT/slurm-17.conf
cp /etc/slurm/gres.conf $OUT/gres-17.conf
if [ "$ACCT" = acct ]; then
  # An account alice has no association with.
  sacctmgr -i add account other Cluster=fixture Description=other Organization=fixture >&2
fi

# tsb k 'extra' [partition] [time]: sbatch --test-only, with the options
# Submit gives a job, and extra after them.
tsb() {
  local k=$1 extra=$2 part=${3:-debug} time=${4:-2}
  mkdir -p /tmp/sub$k; chown alice:alice /tmp/sub$k
  echo "sbatch --test-only --parsable --no-requeue --export=ALL --job-name=meridian-t$k-1 --output=/tmp/sub$k/out --chdir=/tmp/sub$k --partition=$part --time=$time --nodes=1$extra"
}

# ---- sbatch's options -----------------------------------------------------
cap 17a-sbatch-help 'sbatch --help'
cap 17b-sbatch-usage 'sbatch --usage'
cap 17c-sbatch-unknown-option "$(tsb 101 ' --nosuch=1')" "$SLEEP"
cap 17d-sbatch-ambiguous-option "$(tsb 101 ' --me=1')" "$SLEEP"
cap 17e-sbatch-argument-not-allowed "$(tsb 101 ' --hold=1')" "$SLEEP"

# ---- --test-only ----------------------------------------------------------
cap 18a-test-only-idle "SLURM_TIME_FORMAT=%s $(tsb 102 '')" "$SLEEP"
cap 18b-test-only-idle-default-format "$(tsb 102 '')" "$SLEEP"
cap 18c-test-only-resources "SLURM_TIME_FORMAT=%s $(tsb 102 ' --ntasks-per-node=1 --cpus-per-task=2 --mem=100M --gres=gpu:tesla:1')" "$SLEEP"
cap 18d-sbatch-busy "$(sb 103 ' --cpus-per-task=2')" "$SLEEP"; B=$(jid 18d-sbatch-busy)
wait_state "$B" RUNNING 60
cap 18e-test-only-busy "SLURM_TIME_FORMAT=%s $(tsb 104 ' --ntasks-per-node=1 --cpus-per-task=1')" "$SLEEP"
cap 18f-test-only-busy-default-format "$(tsb 104 ' --ntasks-per-node=1 --cpus-per-task=1')" "$SLEEP"
cap 18g-squeue-busy-start-end "SLURM_TIME_FORMAT=%s squeue --noheader --jobs=$B --format='%S|%e'"
scancel "$B"
wait_state "$B" CANCELLED 60
sleep 5
cap 18h-test-only-constraint "$(tsb 105 ' --constraint=nosuch')" "$SLEEP"
cap 18i-test-only-over-partition-time "$(tsb 105 '' debug 20)" "$SLEEP"
cap 18j-test-only-qos-nosuch "$(tsb 105 ' --qos=nosuch')" "$SLEEP"
cap 18k-test-only-account-nosuch "$(tsb 105 ' --account=nosuch')" "$SLEEP"
if [ "$ACCT" = acct ]; then
  cap 18l-test-only-account-other "$(tsb 105 ' --account=other')" "$SLEEP"
fi
cap 18m-test-only-mem-too-big "$(tsb 105 ' --mem=999999999')" "$SLEEP"
cap 18n-test-only-cpus-too-many "$(tsb 105 ' --ntasks-per-node=1 --cpus-per-task=3')" "$SLEEP"
cap 18o-test-only-gpus-too-many "$(tsb 105 ' --gres=gpu:3')" "$SLEEP"
cap 18p-test-only-partition-down "$(tsb 105 '' down)" "$SLEEP"
cap 18q-test-only-partition-hidden "SLURM_TIME_FORMAT=%s $(tsb 105 '' hidden)" "$SLEEP"
cap 18r-test-only-partition-nosuch "$(tsb 105 '' nosuch)" "$SLEEP"
cap 18s-test-only-time-bogus "$(tsb 105 '' debug bogus)" "$SLEEP"
cap 18t-test-only-dir-missing "sbatch --test-only --parsable --no-requeue --export=ALL --job-name=meridian-t106-1 --output=/nonexistent/out --chdir=/nonexistent --partition=debug --time=2 --nodes=1" "$SLEEP"
cap 18u-test-only-quiet "SLURM_TIME_FORMAT=%s $(tsb 105 ' --quiet')" "$SLEEP"
cap 18v-test-only-verbose "SLURM_TIME_FORMAT=%s $(tsb 105 ' --verbose')" "$SLEEP"
cap 18w-test-only-begin "SLURM_TIME_FORMAT=%s $(tsb 105 ' --begin=now+1hour')" "$SLEEP"

# ---- what sbatch prints, and a repeated option -----------------------------------
cap 19a-sbatch-quiet "$(sb 107 ' --hold --quiet')" "$SLEEP"
cap 19b-sbatch-verbose "$(sb 108 ' --hold --verbose')" "$SLEEP"
cap 19c-sbatch-repeated-mem "$(sb 109 ' --hold --mem=100M --mem=200M')" "$SLEEP"; R1=$(jid 19c-sbatch-repeated-mem)
cap 19d-sbatch-repeated-gres "$(sb 110 ' --hold --gres=gpu:tesla:1 --gres=gpu:2')" "$SLEEP"; R2=$(jid 19d-sbatch-repeated-gres)
cap 19e-sbatch-repeated-cpus "$(sb 111 ' --hold --ntasks-per-node=1 --cpus-per-task=1 --cpus-per-task=2')" "$SLEEP"; R3=$(jid 19e-sbatch-repeated-cpus)
cap 19f-sbatch-prefix-repeated-partition "$(sb 112 ' --hold --comm=prefix --partition=hidden --partition=debug')" "$SLEEP"; R4=$(jid 19f-sbatch-prefix-repeated-partition)
[ -n "$R1" ] && cap 19g-scontrol-show-job-repeated-mem "scontrol --oneliner show job $R1"
[ -n "$R2" ] && cap 19h-scontrol-show-job-repeated-gres "scontrol --oneliner show job $R2"
[ -n "$R3" ] && cap 19i-scontrol-show-job-repeated-cpus "scontrol --oneliner show job $R3"
[ -n "$R4" ] && cap 19j-scontrol-show-job-prefix-repeated-partition "scontrol --oneliner show job $R4"
echo "19c=$R1 --mem=100M --mem=200M; 19d=$R2 --gres=gpu:tesla:1 --gres=gpu:2; 19e=$R3 --cpus-per-task=1 --cpus-per-task=2; 19f=$R4 --comm=prefix --partition=hidden --partition=debug" > $OUT/JOBS-17.txt

# ---- sinfo ------------------------------------------------------------------------
cap 20a-sinfo-nodes "sinfo --noheader --Node --partition=debug --format='%N|%c|%m|%G'"
cap 20b-sinfo-nodes-hidden "sinfo --noheader --Node --partition=hidden --format='%N|%c|%m|%G'"
cap 20c-sinfo-nodes-all "sinfo --noheader --all --Node --partition=hidden --format='%N|%c|%m|%G'"
cap 20d-sinfo-nodes-down "sinfo --noheader --Node --partition=down --format='%N|%c|%m|%G'"
cap 20e-sinfo-nodes-nosuch "sinfo --noheader --Node --partition=nosuch --format='%N|%c|%m|%G'"
cap 20f-sinfo-summary "sinfo --noheader --partition=debug --format='%c|%m|%G'"
cap 20g-scontrol-show-partition-caps 'scontrol --all --oneliner show partition'

scancel -u alice
