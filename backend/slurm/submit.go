package slurm

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/parallelworks/meridian/backend/batch"
	"github.com/parallelworks/meridian/problems"
)

// Submit submits job with sbatch --parsable, its script on standard
// input, each option an argument of its own. It is never requeued; its
// output and working directory are its submission's. A refusal that won't
// pass is a *batch.Rejected; a busy controller, or a limit on how many
// jobs the user may submit, an error to try again.
//
// sbatch runs without SLURM_JWT, with --export=ALL: it copies its
// environment into the job's, which the scheduler keeps, and any --export
// but ALL, NIL or NONE copies every SLURM_ variable it has back into the
// job's, a token among them (testdata's *-auth). Where sbatch can't
// authenticate without the token, as on a login node without munge,
// submitting is scheduler_token_required, rather than the token stored in
// a job.
func (s *Scheduler) Submit(ctx context.Context, job *batch.Job) (string, error) {
	environ, withheld, err := submitEnviron(job)
	if err != nil {
		return "", err
	}
	out, err := s.run(ctx, "sbatch", submitArgs(job), environ, job.Script)
	if ee, ok := errors.AsType[*exitError](err); ok {
		return "", classify(ee, withheld)
	}
	if err != nil {
		return "", err
	}
	id, _, _ := strings.Cut(strings.TrimSpace(out), ";")
	if !jobID(id) {
		return "", fmt.Errorf("slurm: sbatch printed %q, not a job's ID", batch.Said(out))
	}
	return id, nil
}

// submitEnviron returns the environment sbatch submits job in, its own
// but what changes what sbatch does, and SLURM_JWT, and whether a token
// was withheld; or scheduler_cluster_variable where its environment would
// send it to another cluster than job's.
func submitEnviron(job *batch.Job) ([]string, bool, error) {
	if err := otherCluster(job.Environ, job.Cluster); err != nil {
		return nil, false, err
	}
	environ := commandEnviron(job.Environ)
	withheld := getenv(environ, "SLURM_JWT") != ""
	environ = slices.DeleteFunc(environ, func(kv string) bool { return strings.HasPrefix(kv, "SLURM_JWT=") })
	return environ, withheld, nil
}

// estimatePattern is sbatch --test-only's estimate, on its standard error,
// in every release (testdata's 18a–18w): the time it would start the job.
var estimatePattern = regexp.MustCompile(`(?m)^sbatch: Job \d+ to start at (\S+) using `)

// Estimate asks sbatch --test-only when Slurm would start job: with the
// options Submit would give it, its script on standard input, in the
// environment Submit would submit it in, and SLURM_TIME_FORMAT=%s, so that
// the time is Unix seconds, as each release prints it (18a), or else in
// its default form, in the local time (18b). A refusal is
// estimateRefused's.
func (s *Scheduler) Estimate(ctx context.Context, job *batch.Job) (time.Time, error) {
	environ, withheld, err := submitEnviron(job)
	if err != nil {
		return time.Time{}, err
	}
	_, stderr, err := s.runBoth(ctx, "sbatch", append([]string{"--test-only"}, submitArgs(job)...), append(environ, "SLURM_TIME_FORMAT=%s"), job.Script)
	if ee, ok := errors.AsType[*exitError](err); ok {
		return time.Time{}, estimateRefused(ee, withheld)
	}
	if err != nil {
		return time.Time{}, err
	}
	return parseEstimate(stderr)
}

// permanent are the controller's refusals of --test-only, after
// "allocation failure: ", that real sbatch makes of the same job too, as
// "Batch job submission failed: ", in each release that was captured
// making them (testdata's pairs, NNa and NNb): a constraint no node of
// the partition has (27), an account the user has no association with,
// where associations are enforced (23.11.4-accounting/32, 33), a QoS
// that isn't there, where QoS is (23.11.4-accounting/41), a time limit,
// or more nodes, than the partition allows, where EnforcePartLimits=ALL
// (40, 43), more nodes than its MaxNodes, where EnforcePartLimits is ANY
// or ALL (70, 73), and a partition there isn't (18r, 15a).
//
// Requested node configuration is not available isn't one: --test-only
// says it of a job whose nodes are drained, down or reserved, which real
// sbatch takes, and which pends (22–25), as of one no node could ever run
// (28–31), which the driver's offers leave out where they can tell.
var permanent = []string{
	"Invalid feature specification",
	"Invalid account or account/partition combination specified",
	"Invalid qos specification",
	"Requested time limit is invalid (missing or exceeds some limit)",
	"More processors requested than permitted",
	"Node count specification invalid",
	"Invalid partition name specified",
}

// estimateRefused returns what a failed sbatch --test-only says of its
// job: classify's error, of what passes, as a busy controller, or of a
// token sbatch can't do without; a *batch.Rejected only where real sbatch
// would refuse the job too: sbatch's own refusal, of the options, which
// it would refuse alike, or the controller's, where it is one of
// permanent; and otherwise nil, for no estimate, which Estimate gives as
// the zero time, as of a job whose nodes are drained, which real sbatch
// takes, and queues.
func estimateRefused(e *exitError, withheld bool) error {
	err := classify(e, withheld)
	if _, ok := errors.AsType[*batch.Rejected](err); !ok {
		return err
	}
	failed := ""
	for line := range strings.Lines(e.stderr) {
		if f, ok := strings.CutPrefix(strings.TrimSpace(line), "allocation failure: "); ok {
			failed = f
		}
	}
	if failed == "" || slices.Contains(permanent, failed) {
		return err
	}
	return nil
}

// parseEstimate reads sbatch --test-only's estimate, in Unix seconds, or
// as Slurm's default time format gives it, in the local time.
func parseEstimate(stderr string) (time.Time, error) {
	m := estimatePattern.FindStringSubmatch(stderr)
	if m == nil {
		return time.Time{}, fmt.Errorf("slurm: sbatch --test-only said %q, without when the job would start", batch.Said(stderr))
	}
	if t, ok := epoch(m[1]); ok {
		return t, nil
	}
	t, err := time.ParseInLocation("2006-01-02T15:04:05", m[1], time.Local)
	if err != nil {
		return time.Time{}, fmt.Errorf("slurm: sbatch --test-only said the job would start at %q, which can't be read", batch.Said(m[1]))
	}
	return t, nil
}

// submitArgs returns sbatch's arguments for job: the member's directives
// after the options no directive gives, and before those of its settings
// and the job's resources, so that where a directive sets what one of
// them does, the driver's, which sbatch reads last, wins (testdata's
// 19c–19j).
func submitArgs(job *batch.Job) []string {
	args := []string{
		"--parsable", "--no-requeue", "--export=ALL", "--job-name=" + job.Name,
		// sbatch reads % in an output's path as a pattern, as %j.
		"--output=" + strings.ReplaceAll(filepath.Join(job.Dir, batch.OutFile), "%", "%%"), "--chdir=" + job.Dir,
	}
	set := job.Settings
	for _, d := range set.Directives {
		args = append(args, d.Args...)
	}
	for _, o := range []struct{ name, value string }{
		{"partition", set.Partition}, {"account", set.Account}, {"qos", set.QOS}, {"reservation", set.Reservation},
	} {
		if o.value != "" {
			args = append(args, "--"+o.name+"="+o.value)
		}
	}
	if set.Nodes > 0 {
		args = append(args, "--nodes="+strconv.Itoa(set.Nodes))
	}
	if set.Exclusive {
		args = append(args, "--exclusive")
	}
	if set.Oversubscribe {
		args = append(args, "--oversubscribe")
	}
	if set.CPUsPerTask > 0 {
		args = append(args, "--cpus-per-task="+strconv.Itoa(set.CPUsPerTask))
	}
	if job.WalltimeSeconds > 0 {
		// Slurm keeps time limits in whole minutes.
		args = append(args, "--time="+strconv.FormatInt((job.WalltimeSeconds+59)/60, 10))
	}
	r := job.Resources
	if r.MilliCPU > 0 {
		// One task on each node, which holds the job's cores, as --mem
		// and --gres are per node: with --ntasks=1, sbatch would make a
		// job of more nodes one of a node.
		args = append(args, "--ntasks-per-node=1", "--cpus-per-task="+strconv.FormatInt((r.MilliCPU+999)/1000, 10))
	}
	if r.Memory > 0 {
		args = append(args, "--mem="+strconv.FormatInt((r.Memory+(1<<20)-1)>>20, 10)+"M")
	}
	if r.GPU > 0 {
		gres := "gpu:"
		if set.GPUType != "" {
			gres += set.GPUType + ":"
		}
		args = append(args, "--gres="+gres+strconv.Itoa(r.GPU))
	}
	return args
}

// jobID reports whether id is a job's ID as sbatch --parsable gives it.
func jobID(id string) bool {
	return id != "" && strings.Trim(id, "0123456789") == ""
}

// transient are slurm_strerror's texts for a controller that is busy, or
// can't be reached, or can't reach its database, or a queue that is full,
// which pass; and an authentication that failed, as while munged restarts
// (testdata's *-auth/06).
var transient = []string{
	"Socket timed out on send/recv operation",
	"Zero Bytes were transmitted or received",
	"Communication connection failure",
	"Message send failure",
	"Message receive failure",
	"Resource temporarily unavailable",
	"Slurm backup controller in standby mode",
	"Controller is in standby mode, try a different controller",
	"Unable to connect to database",
	"Unable to create job record, try again",
	"Requested nodes are busy",
	authFailed,
}

// transientPrefixes are those of slurm_strerror's texts that end
// otherwise in each release: "(connect failure)", and 23.02's "please
// retry momentarily", or "later".
var transientPrefixes = []string{"Unable to contact slurm controller", "Rate limit exceeded"}

// authFailed is slurm_strerror's text for an authentication that failed.
const authFailed = "Protocol authentication error"

// policy is slurm_strerror's text for a job a limit refuses, which passes
// only for a limit on how many jobs the user may submit, as the reason
// sbatch says before it names, as QOSMaxSubmitJobPerUserLimit.
const policy = "Job violates accounting/QOS policy"

// submitLimitPattern is a reason Slurm names a limit on how many jobs the
// user may submit by, as a whole line: a job_submit plugin's own line can
// mention one.
var submitLimitPattern = regexp.MustCompile(`^(Assoc|QOS)\w*SubmitJob\w*Limit$`)

// getoptPattern is a refusal of getopt_long's, of an option sbatch doesn't
// have, can't tell, or takes a value of otherwise (testdata's 17c–17e).
var getoptPattern = regexp.MustCompile(`^sbatch: (unrecognized option|invalid option|option .* (is ambiguous|requires an argument|doesn't allow an argument))`)

// classify returns the error of a failed sbatch, whose environment had a
// token withheld or not: scheduler_token_required where the token was,
// and sbatch couldn't authenticate without it; a *batch.Rejected with what
// it said, but for what passes, which is an error to try again, as is a
// failure that says nothing. Only the text after "Batch job submission
// failed: " says what the controller said, and only all of it: a
// job_submit plugin's own lines can say anything. A rejection says the
// other lines too, as the limit a policy names, or the plugin's message.
func classify(e *exitError, withheld bool) error {
	var failed string
	var said []string
	submitLimit := false
	for line := range strings.Lines(e.stderr) {
		line = strings.TrimSpace(line)
		// --test-only's refusal, which says what the controller said, as
		// "Batch job submission failed: " does of a submission's (18h).
		if f, ok := strings.CutPrefix(line, "allocation failure: "); ok {
			failed = f
			continue
		}
		// getopt_long's own, of an option a release doesn't have (17c–17e).
		if getoptPattern.MatchString(line) {
			said = append(said, strings.TrimPrefix(line, "sbatch: "))
			continue
		}
		rest, ok := strings.CutPrefix(line, "sbatch: error: ")
		if !ok {
			continue
		}
		if f, ok := strings.CutPrefix(rest, "Batch job submission failed: "); ok {
			failed = f
			continue
		}
		said = append(said, rest)
		submitLimit = submitLimit || submitLimitPattern.MatchString(rest)
	}
	switch {
	case failed == authFailed && withheld:
		return problems.SchedulerTokenRequired.Problem(problems.Params{"host": batch.HostName()})
	case failed != "":
		if slices.Contains(transient, failed) || strings.HasPrefix(failed, policy) && submitLimit ||
			slices.ContainsFunc(transientPrefixes, func(p string) bool { return strings.HasPrefix(failed, p) }) {
			return e
		}
		if len(said) > 0 {
			failed += " (" + strings.Join(said, "; ") + ")"
		}
		return &batch.Rejected{Said: batch.Said(failed)}
	case len(said) > 0:
		// sbatch's own refusal of an option, as of a --time it can't read.
		return &batch.Rejected{Said: batch.Said(strings.Join(said, "; "))}
	}
	return e
}
