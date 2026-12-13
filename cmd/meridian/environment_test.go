//go:build linux || darwin || freebsd

package main

import (
	"context"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/parallelworks/meridian/backend"
	"github.com/parallelworks/meridian/backend/slurm"
	"github.com/parallelworks/meridian/compile"
	"github.com/parallelworks/meridian/internal/schedtest"
	"github.com/parallelworks/meridian/plan"
	"github.com/parallelworks/meridian/problems"
)

// testEnvironments answers a platform's scheduler environments, as a
// platform's Groups resolver does, over the config's groups, which answer
// none: hpc's batch, on the debug partition, a group of one member, whose
// settings SettingsFromParams makes of the environment's defaults and the
// params: a workflow gives, merged as a platform merges them, a null
// overriding none.
type testEnvironments struct{ compile.Groups }

func (e testEnvironments) Environment(ctx context.Context, env plan.Environment) (*backend.Group, error) {
	if env.Cluster != "hpc" || env.Name != "batch" {
		return e.Groups.Environment(ctx, env)
	}
	params := map[string]any{"numNodes": int64(1), "ntasks": int64(1), "exclusive": true, "walltime": "01:00:00"}
	given, _ := env.Params.Get().(map[string]any)
	for k, v := range given {
		if v != nil {
			params[k] = v
		}
	}
	settings, err := slurm.SettingsFromParams("hpc-batch", "debug", plan.DataOf(params))
	if err != nil {
		return nil, err
	}
	return &backend.Group{Name: "hpc-batch", Members: []backend.Member{{Name: "hpc-batch", Backend: "slurm", Isolation: "host", Settings: settings}}}, nil
}

// TestEnvironmentRun checks that meridian run runs a format 1 job whose
// runs-on: names a platform's scheduler environment, with its params:, on
// the member the platform's Groups resolver makes of it with
// slurm.SettingsFromParams, of a fake Slurm cluster: sbatch gets the
// options the params say, the walltime among them, which a job asks for
// whatever its timeout:, and an environment's --oversubscribe where it
// isn't exclusive; a job without a timeout: is placed, and runs, as its
// default timeout, the walltime less the member's margin, fits the
// walltime, where the partition's longer default time less the margin
// wouldn't (walltime_exceeds_member) (what stops it, its deadline, the
// worker's, isn't checked here); a job whose timeout: and the margin
// exceed the walltime runs nowhere (walltime_exceeds_member), but where
// the environment's directive --time, which wins over its parameters,
// holds them; and an environment whose directive the backend refuses
// can't be used, as one the platform doesn't have.
func TestEnvironmentRun(t *testing.T) {
	parallel(t)
	env, cluster, setUp, dir := batchRun(t, func(s *schedtest.State) { s.Partitions[0].DefaultTime = "02:00:00" })
	withEnvironments := func(c *cli) {
		setUp(c)
		c.groups = func(g compile.Groups) compile.Groups { return testEnvironments{g} }
	}
	workflow := writeFile(t, "w.yaml", `jobs:
  timed:
    runs-on:
      environment: {cluster: hpc, name: batch}
      params:
        numNodes: "2"
        ntasks: 2
        cpusPerTask: 1
        walltime: "00:30:00"
        account: proj
        qos: normal
        exclusive: "false"
        schedulerDirectives: |
          #SBATCH --comment=environment # a comment
          # another comment
          #SBATCH -s
    timeout: 10m
    steps:
      - run: echo timed in $SLURM_JOB_ID
  untimed:
    runs-on:
      environment: {cluster: hpc, name: batch}
      params:
        walltime: 30
        exclusive: null
    steps:
      - run: echo untimed in $SLURM_JOB_ID
`)
	r := endedWithin(t, startCommand(t, env, withEnvironments, "run", workflow))
	if r.code != exitOK || !strings.HasSuffix(r.stdout, "run 1 finished: success\n") {
		t.Fatalf("meridian run: %+v\nthe jobs' output:\n%s", r, jobOutput(dir))
	}
	jobs := cluster.State(t).Jobs
	if len(jobs) != 2 {
		t.Fatalf("the cluster's jobs are %+v", jobs)
	}
	// Each job's options, in the order sbatch reads them: the directives,
	// ntasks's first, before the settings, and the walltime, in minutes.
	for _, tc := range []struct {
		key   string
		nodes int
		want  []string
	}{
		{"timed", 2, []string{"--ntasks=2", "--comment=environment", "--partition=debug", "--account=proj", "--qos=normal", "--nodes=2", "--oversubscribe", "--cpus-per-task=1", "--time=30"}},
		{"untimed", 1, []string{"--ntasks=1", "--partition=debug", "--nodes=1", "--exclusive", "--time=30"}},
	} {
		i := slices.IndexFunc(jobs, func(j *schedtest.Job) bool {
			return strings.Contains(r.stdout, tc.key+" step 0| "+tc.key+" in "+strconv.Itoa(j.ID)+"\n")
		})
		if i < 0 {
			t.Errorf("%s ran in none of the cluster's jobs:\n%s", tc.key, r.stdout)
			continue
		}
		j := jobs[i]
		var got []string
		for _, a := range j.Argv {
			if slices.ContainsFunc([]string{"--ntasks=", "--comment=", "--partition=", "--account=", "--qos=", "--nodes=", "--exclusive", "--oversubscribe", "--cpus-per-task=", "--time="}, func(p string) bool { return strings.HasPrefix(a, p) }) {
				got = append(got, a)
			}
		}
		if !slices.Equal(got, tc.want) || j.Nodes != tc.nodes {
			t.Errorf("%s was submitted with %q, on %d nodes, want %q, on %d", tc.key, j.Argv, j.Nodes, tc.want, tc.nodes)
		}
	}

	// 26 minutes and the margin, 5, are more than the walltime, 30.
	long := writeFile(t, "long.yaml", `jobs:
  long:
    runs-on:
      environment: {cluster: hpc, name: batch}
      params: {walltime: "00:30:00"}
    timeout: 26m
    steps:
      - run: echo long
`)
	r = endedWithin(t, startCommand(t, env, withEnvironments, "run", long))
	if r.code != exitInvalid || !strings.Contains(r.stdout+r.stderr, string(problems.WalltimeExceedsMember.Code())) || strings.Contains(r.stdout, "long step 0") {
		t.Errorf("meridian run of a job longer than the walltime: %+v", r)
	}
	if jobs := cluster.State(t).Jobs; len(jobs) != 2 {
		t.Errorf("the job longer than the walltime was submitted: %+v", jobs)
	}

	// The environment's directives win over its parameters, as the
	// platform's script gives them last: a --time longer than the
	// parameters' walltime is the walltime placement holds the job to, and
	// sbatch is given, so a job that fits it, and not the parameters', runs.
	longer := writeFile(t, "longer.yaml", `jobs:
  longer:
    runs-on:
      environment: {cluster: hpc, name: batch}
      params:
        walltime: "00:30:00"
        schedulerDirectives: "#SBATCH -t 1:00:00"
    timeout: 40m
    steps:
      - run: echo longer in $SLURM_JOB_ID
`)
	r = endedWithin(t, startCommand(t, env, withEnvironments, "run", longer))
	jobs = cluster.State(t).Jobs
	if r.code != exitOK || len(jobs) != 3 || !strings.Contains(r.stdout, "longer step 0| longer in "+strconv.Itoa(jobs[2].ID)+"\n") {
		t.Fatalf("meridian run of a job longer than the parameters' walltime, and not the directive's: %+v\nthe jobs: %+v", r, jobs)
	}
	if times := slices.DeleteFunc(slices.Clone(jobs[2].Argv), func(a string) bool { return !strings.HasPrefix(a, "--time") }); !slices.Equal(times, []string{"--time=60"}) {
		t.Errorf("the job longer than the parameters' walltime was submitted with %q", jobs[2].Argv)
	}

	// An environment the backend can't use, and one the platform doesn't
	// have, fail the run as it is created.
	for name, tc := range map[string]struct {
		environment string
		kind        *problems.Kind
	}{
		"refused": {"{cluster: hpc, name: batch}\n      params: {schedulerDirectives: '#SBATCH --output=/tmp/x'}", problems.SchedulerDirectiveRefused},
		"unknown": {"{cluster: hpc, name: other}", problems.EnvironmentUnknown},
	} {
		w := writeFile(t, name+".yaml", "jobs:\n  main:\n    runs-on:\n      environment: "+tc.environment+"\n    steps:\n      - run: echo main\n")
		r := endedWithin(t, startCommand(t, env, withEnvironments, "run", w))
		if r.code != exitInvalid || !strings.Contains(r.stdout+r.stderr, string(tc.kind.Code())) || strings.Contains(r.stdout, "main step 0") {
			t.Errorf("meridian run of an environment %s: %+v", name, r)
		}
	}
	if jobs := cluster.State(t).Jobs; len(jobs) != 3 {
		t.Errorf("the cluster's jobs are %+v", jobs)
	}
}
