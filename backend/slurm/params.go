package slurm

import (
	"encoding/json/jsontext"
	jsonv2 "encoding/json/v2"
	"maps"
	"math"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"github.com/parallelworks/meridian/backend/batch"
	"github.com/parallelworks/meridian/plan"
	"github.com/parallelworks/meridian/problems"
)

// maxSchedulerDirectives is the longest schedulerDirectives a scheduler
// environment gives, in bytes, as format 1's platform bounds it.
const maxSchedulerDirectives = 4096

// SettingsFromParams returns the settings of the member that a platform
// makes of one of its Slurm scheduler environments, which a format 1
// runs-on: environment: names, as a backend.Member's Settings holds them,
// with the keys groups.yaml takes, so that the platform and Meridian read
// an environment's parameters alike. member is the member's name, which
// its problems say; partition is the environment's partition, or "" for
// the cluster's default; and params are the run's params: merged over the
// environment's defaults, a mapping, as format 1's environment schema has
// them, each a number, text or a boolean as YAML or JSON gives it:
//
//   - numNodes, how many nodes, 1 by default: nodes.
//   - ntasks, how many tasks, 1 by default: a directive, --ntasks, before
//     the environment's own. It is given whatever it is, as the
//     platform's own script gives it: with numNodes above it, sbatch gives
//     the job only as many nodes as it has tasks (testdata's 06j). A job
//     whose resources: declare cpu, which Meridian gives as a task a node,
//     doesn't run on the member (scheduler_directive_conflict).
//   - cpusPerTask, the CPUs of each task: cpus-per-task, which such a job
//     doesn't run beside either (member_setting_invalid, of reason cpu).
//   - walltime, as Slurm's --time takes it: minutes, minutes:seconds,
//     hours:minutes:seconds, days-hours, days-hours:minutes or
//     days-hours:minutes:seconds: walltime, in seconds, which a job asks
//     for whatever its timeout:, and which a job's timeout: and the
//     member's margin must fit (walltime_exceeds_member); a job without a
//     timeout: gets it less the margin. Without one, a job asks for its
//     timeout: and the margin, as of any member.
//   - account and qos, names, "" for none: account and qos.
//   - exclusive, true by default: exclusive.
//   - schedulerDirectives, text of at most 4096 bytes, each line of which
//     that isn't empty starts with #: each #SBATCH line's options, up to a
//     #, which starts a comment, as sbatch reads them, are a directive, of
//     those after ntasks's; the other lines are comments, and dropped. As
//     a groups.yaml directive that sets what a setting does, one that sets
//     what a parameter does is refused: --ntasks, and, beside cpusPerTask,
//     --cpus-per-task and --cpus-per-gpu, besides those that set what
//     another setting does, as --nodes and --time.
//
// A number is a whole one, or text of one; a boolean is true or false, or
// text of one; null is a parameter left out, as "" is an account or a QoS. A
// key it doesn't take, a value of another type, or one it can't use, is
// member_setting_invalid, of the first such key, as they sort, by its
// name in params, as is a line of schedulerDirectives that doesn't start
// with #, or holds what a directive can't, as a quote, or more directives
// than a member gives; and a directive sbatch would read otherwise than as
// an option a member gives it, or that sets what a parameter does,
// scheduler_directive_refused: the environment can't be used, rather than
// a parameter of it left out. The settings it returns decode through the
// backend's (Scheduler.Settings), as groups.yaml's do.
func SettingsFromParams(member, partition string, params plan.Data) (jsontext.Value, error) {
	invalid := func(key, reason string) error {
		return problems.MemberSettingInvalid.Problem(problems.Params{"member": member, "key": key, "reason": reason})
	}
	if partition != "" && !namePattern.MatchString(partition) {
		return nil, invalid("partition", "value")
	}
	var m map[string]any
	switch p := params.Get().(type) {
	case nil:
	case map[string]any:
		m = p
	default:
		return nil, invalid("params", "type")
	}
	settings := map[string]any{"nodes": 1, "exclusive": true}
	if partition != "" {
		settings["partition"] = partition
	}
	ntasks := 1
	var directives []string
	for _, key := range slices.Sorted(maps.Keys(m)) {
		v := m[key]
		if v == nil {
			continue
		}
		var err error
		switch key {
		case "numNodes":
			settings["nodes"], err = paramCount(v, key, invalid)
		case "ntasks":
			ntasks, err = paramCount(v, key, invalid)
		case "cpusPerTask":
			settings["cpus-per-task"], err = paramCount(v, key, invalid)
		case "walltime":
			var seconds int64
			if seconds, err = paramWalltime(v, invalid); err == nil {
				settings["walltime"] = seconds
			}
		case "account", "qos":
			var name string
			if name, err = paramName(v, key, invalid); err == nil && name != "" {
				settings[key] = name
			}
		case "exclusive":
			settings["exclusive"], err = paramBool(v, key, invalid)
		case "schedulerDirectives":
			directives, err = schedulerDirectives(member, v, invalid)
		default:
			err = invalid(key, "unknown")
		}
		if err != nil {
			return nil, err
		}
	}
	settings["directives"] = append([]string{"--ntasks=" + strconv.Itoa(ntasks)}, directives...)
	raw, err := jsonv2.Marshal(settings, jsonv2.Deterministic(true))
	if err != nil {
		return nil, err
	}
	// What a member's settings are read as, so that the two can't differ:
	// of the directives, one that sets the CPUs of a task beside
	// cpusPerTask.
	if _, err := new(Scheduler).Settings(member, raw); err != nil {
		return nil, err
	}
	return raw, nil
}

// paramCount reads a count, a whole number of at least 1, or text of one,
// with space around it or not, of at most math.MaxInt32.
func paramCount(v any, key string, invalid func(key, reason string) error) (int, error) {
	var n float64
	switch v := v.(type) {
	case int:
		n = float64(v)
	case int64:
		n = float64(v)
	case float64:
		n = v
	case string:
		i, err := strconv.ParseInt(strings.TrimSpace(v), 10, 64)
		if err != nil {
			return 0, invalid(key, "value")
		}
		n = float64(i)
	default:
		return 0, invalid(key, "type")
	}
	if n < 1 || n > math.MaxInt32 || n != math.Trunc(n) {
		return 0, invalid(key, "value")
	}
	return int(n), nil
}

// paramName reads a name, as Slurm's are (namePattern), or a whole number,
// as YAML reads an account's that is one, or "" for none.
func paramName(v any, key string, invalid func(key, reason string) error) (string, error) {
	var s string
	switch v := v.(type) {
	case string:
		s = strings.TrimSpace(v)
	case int:
		s = strconv.Itoa(v)
	case int64:
		s = strconv.FormatInt(v, 10)
	case float64:
		if v < 0 || v != math.Trunc(v) || v >= 1<<53 {
			return "", invalid(key, "value")
		}
		s = strconv.FormatFloat(v, 'f', -1, 64)
	default:
		return "", invalid(key, "type")
	}
	if s != "" && !namePattern.MatchString(s) {
		return "", invalid(key, "value")
	}
	return s, nil
}

// paramBool reads true or false, or text of one, in any case.
func paramBool(v any, key string, invalid func(key, reason string) error) (bool, error) {
	switch v := v.(type) {
	case bool:
		return v, nil
	case string:
		switch s := strings.TrimSpace(v); {
		case strings.EqualFold(s, "true"):
			return true, nil
		case strings.EqualFold(s, "false"):
			return false, nil
		}
		return false, invalid(key, "value")
	}
	return false, invalid(key, "type")
}

// slurmTimePattern is a time as Slurm's --time takes it, but for INFINITE
// and UNLIMITED, which a member's walltime can't be: minutes,
// minutes:seconds or hours:minutes:seconds; or days-hours,
// days-hours:minutes or days-hours:minutes:seconds.
var slurmTimePattern = regexp.MustCompile(`^(?:(\d+)|(\d+):(\d+)|(\d+):(\d+):(\d+)|(\d+)-(\d+)(?::(\d+)(?::(\d+))?)?)$`)

// paramWalltime reads a walltime as Slurm's --time does, a number of
// minutes among it, as each of its parts counts, as Slurm's
// time_str2secs adds them, in seconds: greater than 0 and at most
// maxWalltime.
func paramWalltime(v any, invalid func(key, reason string) error) (int64, error) {
	var s string
	switch v := v.(type) {
	case string:
		s = strings.TrimSpace(v)
	case int:
		s = strconv.Itoa(v)
	case int64:
		s = strconv.FormatInt(v, 10)
	case float64:
		if v < 0 || v != math.Trunc(v) || v > maxWalltime {
			return 0, invalid("walltime", "value")
		}
		s = strconv.FormatFloat(v, 'f', -1, 64)
	default:
		return 0, invalid("walltime", "type")
	}
	g := slurmTimePattern.FindStringSubmatch(s)
	if g == nil {
		return 0, invalid("walltime", "value")
	}
	var parts [4]int64 // days, hours, minutes, seconds
	set := func(i int, text string) bool {
		if text == "" {
			return true
		}
		n, err := strconv.ParseInt(text, 10, 64)
		parts[i] = n
		return err == nil && n <= maxWalltime
	}
	var ok bool
	switch {
	case g[1] != "":
		ok = set(2, g[1])
	case g[2] != "":
		ok = set(2, g[2]) && set(3, g[3])
	case g[4] != "":
		ok = set(1, g[4]) && set(2, g[5]) && set(3, g[6])
	default:
		ok = set(0, g[7]) && set(1, g[8]) && set(2, g[9]) && set(3, g[10])
	}
	seconds := ((parts[0]*24+parts[1])*60+parts[2])*60 + parts[3]
	if !ok || seconds <= 0 || seconds > maxWalltime {
		return 0, invalid("walltime", "value")
	}
	return seconds, nil
}

// schedulerDirectives reads an environment's schedulerDirectives, v: text
// of at most maxSchedulerDirectives bytes, each line of which that isn't
// empty, or spaces, starts with #, after spaces or not. Each line that
// starts with #SBATCH holds options, up to a #, even within one, where
// sbatch stops reading the line (TestLiveScriptDirectives), each split on
// spaces and tabs as sbatch splits them: they are one directive, of at
// most maxDirectiveLen bytes, which sbatch reads as parseDirective does,
// but for --ntasks, which the environment's ntasks sets, refused as
// Meridian's. Every other line is a comment, but one that starts with
// #SBATCH after spaces, which sbatch reads as a comment, and the
// platform's script may give without them. Of that, of what a directive
// can't hold, a quote or a backslash, which sbatch reads as a shell does,
// and of more directives than a member gives, it is
// member_setting_invalid, rather than read otherwise than sbatch would;
// and of a directive it refuses, scheduler_directive_refused.
func schedulerDirectives(member string, v any, invalid func(key, reason string) error) ([]string, error) {
	const key = "schedulerDirectives"
	text, ok := v.(string)
	if !ok {
		return nil, invalid(key, "type")
	}
	if len(text) > maxSchedulerDirectives {
		return nil, invalid(key, "value")
	}
	var out []string
	for line := range strings.Lines(text) {
		trimmed := strings.TrimSpace(line)
		if trimmed == "" {
			continue
		}
		if !strings.HasPrefix(trimmed, "#") {
			return nil, invalid(key, "value")
		}
		rest, ok := strings.CutPrefix(line, "#SBATCH")
		if !ok {
			// sbatch reads no #SBATCH after a space, and the platform's
			// script may hold the line as it is, or without them.
			if strings.HasPrefix(trimmed, "#SBATCH") {
				return nil, invalid(key, "value")
			}
			continue
		}
		rest, _, _ = strings.Cut(rest, "#")
		// C's isspace, in the C locale, as sbatch splits them: never a
		// space of Unicode's other than ASCII's.
		d := strings.Join(strings.FieldsFunc(rest, func(r rune) bool { return strings.ContainsRune(" \t\n\v\f\r", r) }), " ")
		if d == "" {
			continue
		}
		if !validDirective(d) {
			return nil, invalid(key, "value")
		}
		dir, err := parseDirective(member, d)
		if err != nil {
			return nil, err
		}
		if slices.ContainsFunc(dir.Args, func(a string) bool { return strings.HasPrefix(a, "--ntasks=") }) {
			return nil, problems.SchedulerDirectiveRefused.Problem(problems.Params{"member": member, "directive": batch.Said(d), "option": "--ntasks", "reason": refusedMeridian})
		}
		out = append(out, d)
	}
	// One of the member's directives is ntasks's.
	if len(out) > maxDirectives-1 {
		return nil, invalid(key, "value")
	}
	return out, nil
}
