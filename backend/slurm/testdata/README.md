# Slurm's output, captured

What Slurm's commands print, and their exit statuses, on real one-node
clusters, which the backend's parsers, and the fake cluster of
`internal/schedtest`, follow. Each directory is one release:

| Directory | Release | Image | Accounting | cgroups |
| --- | --- | --- | --- | --- |
| `21.08.5` | Ubuntu's `slurm-wlm` 21.08.5 | `ubuntu@sha256:076e7bf82319619f28dd0aa9c02ab34b055ad37100395b4f49a2ffba04fb5e11` (22.04) | none | `proctrack/linuxproc` |
| `23.11.4` | Ubuntu's `slurm-wlm` 23.11.4 | `ubuntu@sha256:fe81560990fae86dc4743202b2cb4d3df98d0bcf949173cecef15ce1127ef852` (24.04) | none | v2 |
| `23.11.4-accounting` | the same | the same | `slurmdbd`, MariaDB | v2 |
| `24.11.5` | Debian's `slurm-wlm` 24.11.5 | `debian@sha256:9c6e381421d0f48d1b8133e573f33c185ee16cbf505eda9c4a8a4791b25ea8a6` (trixie) | none | v2 |

## Capturing them again

From `capture/`, as a user who runs Docker:

```sh
./run.sh ubuntu-22.04 ../21.08.5 noacct
./run.sh ubuntu-24.04 ../23.11.4 noacct
./run.sh ubuntu-24.04 ../23.11.4-accounting acct
./run.sh debian-trixie ../24.11.5 noacct
```

`run.sh` builds the image `Dockerfile.<name>` describes, from the base
image above, pinned by its digest, with the distribution's packages as
its mirrors have them that day (`dpkg.txt` says which were installed);
runs `capture.sh` in a container of it, `--privileged --init --hostname
n1`; and copies what it captured out. `capture.sh` starts munged,
slurmctld and slurmd as root, with the `slurm.conf` beside the output
(`cgroup.conf` too where cgroups were used), runs each command as the user
`alice`, uid 1001, and writes:

- `commands.txt`, each capture's command line;
- `NN-name.stdout`, `.stderr` and `.exit`, what it printed and its exit
  status, and `.stdin`, its standard input; a file that would be empty
  was left out;
- `JOBS.txt`, what each job was;
- `05-job-env.txt` and `05-job-cgroup.txt`, a batch job's environment and
  its `/proc/self/cgroup`;
- `NOTES.txt`, where something didn't go as the script meant.

`./run-auth.sh ubuntu-22.04 ../21.08.5-auth` and `./run-auth.sh
debian-trixie ../24.11.5-auth` capture the token cases (below).

Nothing in them was edited. These were captured on 2026-11-06.

`run.sh` copies only what the directory doesn't have yet: a file it has
is kept, and one captured again that differs from it is said. With a
fourth argument, `17`, `capture.sh` takes only the captures from 17 on
(`capture/capture-17.sh`), which it otherwise takes after the rest: it
sets the cluster up again with two GPUs, as `gres`, and two partitions
that cap a node (`slurm-17.conf`, `gres-17.conf`), and writes its command
lines to `commands-17.txt` and its jobs to `JOBS-17.txt`. Those were
captured on 2026-12-09, with `./run.sh <image> <directory> noacct|acct
17`, from images built from the same layers as the rest, whose packages,
as `dpkg.txt` says them, and whose `slurm.conf`, were the same.

With `21`, `capture.sh` takes only those from 21 on
(`capture/capture-21.sh`), which it otherwise takes after 17's: pairs of
`--test-only` and real `sbatch` of the same job, `NNa` and `NNb`, and,
where `sbatch` took the job, why it pends, `NNc`. It sets the cluster up
three times (`slurm-21a.conf`, `slurm-21b.conf`, `slurm-21c.conf`), and
writes its command lines to `commands-21.txt` and its jobs to
`JOBS-21.txt`. Those were captured on 2026-12-09 too, with `./run.sh
<image> <directory> noacct|acct 21`.

With `60`, `capture.sh` takes only those from 60 on
(`capture/capture-60.sh`), which it otherwise takes after 21's: of a
cluster of n1, which keeps 200 of its 1000 megabytes for the system,
and n2, n3, down, and n9, FUTURE, set up three times, of
`SelectTypeParameters` `CR_CPU` and `EnforcePartLimits=NO`, of
`CR_Core_Memory`, `ANY`, and a partition of its own `CR_Core`, and of
`CR_CPU_Memory`, `ALL` (`slurm-60a.conf`, `slurm-60b.conf`,
`slurm-60c.conf`); its command lines are in `commands-60.txt` and its
jobs in `JOBS-60.txt`. Those were captured on 2026-12-09 too, with
`./run.sh <image> <directory> noacct|acct 60`.

With `75`, `capture.sh` takes only those from 75 on
(`capture/capture-75.sh`), which it otherwise takes after 60's: of n1,
which keeps 200 of its 1000 megabytes for the system, and a partition,
`own`, of its own `SelectTypeParameters`, of three clusters: `CR_CPU`
and a partition of `CR_Core_Memory`, `CR_CPU_Memory` and one of
`CR_Core`, and `CR_Core,CR_ONE_TASK_PER_CORE` and one of
`CR_Core_Memory` (`slurm-75a.conf`, `slurm-75b.conf`,
`slurm-75c.conf`); its command lines are in `commands-75.txt` and its
jobs in `JOBS-75.txt`. Those were captured on 2026-12-09 too, with
`./run.sh <image> <directory> noacct|acct 75`.

## What they show

- `--nodes=2 --ntasks=1` gets one node: sbatch says it can't run 1
  process on 2 nodes (`06j`, `06l`); `--ntasks-per-node=1` keeps two
  (`06k`, `06m`).
- squeue's short options fail under `POSIXLY_CORRECT` (`11c`), and its
  long ones with `=` don't (`11d`).
- A hidden partition, and its jobs, are listed only with `--all` (`03`,
  `03b`, `10`, `10b`).
- 23.11 without accounting says `InvalidAccount` of a job that waits for
  CPUs, and then runs it (`23.11.4/07a`).
- A drained node's job pends for `ReqNodeNotAvail`, not
  `PartitionNodeLimit` (`16b`). A down node's wasn't captured.
- scancel says nothing, and exits 0, of a job that runs, has ended, or
  that the cluster doesn't know (`06g`, `14a`–`14c`).
- sbatch's own options, as `--help` and `--usage` list them (`17a`,
  `17b`), are fewer than getopt_long takes: Slurm's source has hidden
  ones, as `--test-only` and `--tasks-per-node`; and 24.11's `--help`
  still lists `--power`, which 24.11's sbatch doesn't take. getopt_long
  takes an unambiguous start of an option's name, as `--comm` for
  `--comment` (`19f`, `19j`). An option it doesn't know, one it can't
  tell, and a value given to an option that takes none, each end sbatch
  with status 255 and a line of getopt's own, without `error:` (`17c`–
  `17e`).
- An option given twice takes its last value: `--mem` (`19c`, `19g`),
  `--gres`, whose two values aren't merged (`19d`, `19h`),
  `--cpus-per-task` (`19e`, `19i`) and `--partition` (`19f`, `19j`).
- `--test-only` prints, on its standard error, and exits 0, `sbatch: Job
  N to start at <time> using …`, the time in `SLURM_TIME_FORMAT`'s `%s`,
  Unix seconds, where it is set, in each release (`18a`, `18c`, `18e`,
  `18q`, `18w`), and else in the local time, as `2026-12-09T01:13:10`
  (`18b`, `18f`). On an idle node the time is now; on a busy one, when
  the job that holds it ends (`18e`, `18g`). A refusal of the
  controller's is `allocation failure: <why>`, without `sbatch:`, and
  exit 1: a constraint no node has (`18h`), more memory, CPUs or GPUs
  than any node has (`18m`–`18o`), a partition there isn't (`18r`), and,
  with accounting, an account the user has no association with
  (`23.11.4-accounting/18k`, `18l`). Without accounting, an account or
  a QoS that isn't there gets a time all the same (`18j`, `18k`), and so
  does a QoS that isn't there
  with accounting, whose `AccountingStorageEnforce` is `associations`
  alone (`23.11.4-accounting/18j`); and so do a time longer than the
  partition allows, with `EnforcePartLimits=NO` (`18i`), a partition
  that is down (`18p`), and a working directory and output that aren't
  there (`18t`). A `--time` sbatch can't read is its own refusal, exit
  255 (`18s`).
- `--quiet` keeps `--test-only`'s line, and `--parsable`'s job ID, from
  being printed (`18u`, `19a`); `--verbose` adds its own lines on
  standard error (`18v`, `19b`).
- sinfo refuses `--all` with `--partition` (`20c`), and lists a hidden
  partition's nodes, and a down one's, when it is named (`20b`, `20d`);
  of a partition there isn't, it prints nothing, and exits 0 (`20e`).
  `--Node` gives each node a line of its own: `%c` its CPUs, `%m` its
  memory in megabytes and `%G` its gres, as `gpu:tesla:2` (`20a`).
  `scontrol show partition` shows `MaxCPUsPerNode` and `MaxMemPerNode`,
  or `MaxMemPerCPU` in its place where it is set (`20g`).
- `--test-only`'s refusal and real `sbatch`'s of the same job (`22`–`54`):
  of a node drained (`22`), down (`24`) or in a plain reservation
  (`25`), and of a constraint only a drained node has (`23`),
  `--test-only` says `Requested node configuration is not available`,
  and real `sbatch` takes the job, which pends; a MAINT reservation gets
  an estimate, at its end (`26`). The same text is `--test-only`'s of
  what no node has, as more memory, CPUs or GPUs, or a GPU type, than
  any node has (`28`–`31`, `52`, `54`), which real `sbatch` refuses,
  but 21.08 and 23.11 queue more CPUs than a node has (`30`). Where
  `--test-only` refuses with another text, real `sbatch` refuses the same
  job with it too, in each release: `Invalid feature specification`, of
  a constraint no node has (`27`); `Invalid account or account/partition
  combination specified`, where associations are enforced
  (`23.11.4-accounting/32`, `33`); `Invalid qos specification`, where
  QoS is (`23.11.4-accounting/41`); and `Requested time limit is invalid
  (missing or exceeds some limit)` and `More processors requested than
  permitted`, where `EnforcePartLimits=ALL` (`40`, `43`). Without
  accounting, or with associations alone enforced, an account or a QoS
  that isn't there gets an estimate, and the job is taken (`32`, `34`,
  `41`).
- `scontrol --all --oneliner show node` shows each node's partitions,
  hidden ones only with `--all` (`36`, `36b`), `CPUTot`, `RealMemory`,
  `Gres`, and, where they are set, `MemSpecLimit`, `CoreSpecCount` and
  `CPUSpecList`; from 23.11, `CPUEfctv`, its CPUs but those kept for the
  system (`50`). sinfo's `%c` and `%m` leave nothing out for them (`51`),
  and Slurm refuses a job that needs what is kept (`52`, `54`), and
  takes one that fits in the rest (`53`).
- What a node keeps for the system of its memory is kept from jobs only
  where they are given memory: of `CR_CPU`, a job of 950 of the 1000
  megabytes, 200 of which are kept, runs (`63`); of `CR_Core_Memory`,
  `sbatch` refuses it, and runs one of 750 (`67`, `68`); and so does a
  partition of its own `CR_Core` run the 950 (`69`). `scontrol show
  config` shows `SelectTypeParameters` in capitals, as `CR_CPU`,
  `CR_CORE_MEMORY` and `CR_CPU_MEMORY` (`60`, `65`, `71`), and `show
  partition` a partition's own, as `CR_CORE`, or `NONE` (`61`, `66`).
- `show partition` names a partition's nodes as a list, as `n[1-3,9]`,
  a FUTURE node among them, and so for `Nodes=ALL` (`61`). `scontrol show
  node` takes such a list, in each release, and shows those it has; of a
  FUTURE node, or one there isn't, it says `Node n9 not found` on its
  standard output, and exits 1 (`62`–`62f`).
- More nodes than a partition's `MaxNodes`: of `EnforcePartLimits=NO`,
  `--test-only` says `Requested node configuration is not available` and
  `sbatch` takes the job, which pends for `PartitionNodeLimit` (`64`); of
  `ANY` and `ALL`, both refuse it, `Node count specification invalid`
  (`70`, `73`).
- A partition's own `SelectTypeParameters` counts only where the
  cluster's type is of cores or sockets, as Slurm's select plugin takes
  it (`_setup_cr_type`): a partition of `CR_Core_Memory` of a cluster of
  `CR_CPU` runs a job of 950 of the 1000 megabytes, 200 of which are kept
  (`77`), and one of `CR_Core` of a cluster of `CR_CPU_Memory` refuses
  it (`79`), though `show partition` shows each partition's own (`76`,
  `78`); one of `CR_Core_Memory` of a cluster of `CR_Core` refuses it,
  and runs one of 750 (`81`, `82`), and the cluster's other partition
  runs the 950 (`83`). `show config` shows a type and a flag as
  `CR_CORE,CR_ONE_TASK_PER_CORE` (`80`).

## Tokens and munge

`capture/capture-auth.sh`, which `capture/run-auth.sh` runs as `run.sh`
runs `capture.sh`, captures `21.08.5-auth` and `24.11.5-auth`: a cluster
whose controller also takes JWTs (`AuthAltTypes=auth/jwt`) where the
release's packages have `auth_jwt.so`, as Ubuntu 22.04's do and Debian
trixie's don't. A job prints its environment with a token's value as
`<token>`, and `commands.txt` writes the token `$TOK`, so no token is
kept. They show:

- `--export=ALL` gives a job sbatch's environment, a token among it
  (`01`, `03`).
- Any `--export` with a variable after `ALL` copies every `SLURM_`
  variable of sbatch's back over what it says, a token among them, and
  has the job read the user's login environment, `SLURM_GET_USER_ENV=1`
  (`02`, `04`): Slurm's `env_merge_filter`. No `--export` keeps a token
  out of a job.
- squeue takes a token (`05`).
- Without munge, sbatch and squeue can't authenticate (`06`, `07`), but
  for a token (`08`).

So the backend never gives sbatch a token, and a login node where sbatch
can't do without one is `scheduler_token_required`.

Debian 12's 22.05.8 isn't here: its slurmd needs systemd, over D-Bus, to
make the cgroup v2 scope of its steps, which a container without systemd
doesn't have.
