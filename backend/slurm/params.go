package slurm

import (
	"encoding/json/jsontext"
	jsonv2 "encoding/json/v2"
	"errors"
	"maps"
	"math"
	"regexp"
	"slices"
	"strconv"
	"strings"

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
//   - ntasks, how many tasks, 1 by default: a directive, --ntasks, the
//     member's first. It is given whatever it is, as the platform's own
//     script gives it: with numNodes above it, sbatch gives the job only
//     as many nodes as it has tasks (testdata's 06j). A job whose
//     resources: declare cpu, which Meridian gives as a task a node,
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
//   - (no parameter): oversubscribe, which only a directive gives.
//   - schedulerDirectives, text of at most 4096 bytes, each line of which
//     that isn't empty starts with #: each #SBATCH line's options, up to a
//     #, which starts a comment, as sbatch reads them, are a directive,
//     after ntasks's; the other lines are comments, and dropped.
//
// The environment's directives win over its parameters, as the platform's
// own script gives them after the options of its parameters, which sbatch
// reads first (foldDirectives): an option that sets what a parameter, or
// one of the member's settings, sets, --ntasks, --cpus-per-task, --time,
// --nodes, --account, --qos, --reservation, --partition, --exclusive, and
// --oversubscribe, sets it in their place, the last of several winning,
// but that sbatch won't take --oversubscribe beside any --exclusive, which
// the platform's script gives where exclusive is true, as of sbatch's
// options, each read as getopt_long reads it, a start of its name, a short
// form, and its value after = or as the next argument among it. Every
// other option is a directive, as a groups.yaml member's, refused where
// one would be, as --output, --chdir or --array.
//
// A count is a whole number, or text of one, as 2 or 2.0; a boolean is
// read as format 1 reads one (plan.ParseBool); null is a parameter left
// out, and so is blank text of cpusPerTask, account or qos, but not of
// numNodes, ntasks, walltime or exclusive, which is refused. A
// key it doesn't take, a value of another type, or one it can't use, is
// member_setting_invalid, of the first such key, as they sort, by its
// name in params, as is a line of schedulerDirectives that doesn't start
// with #, or holds what a directive can't, as a quote, or more directives
// than a member gives; and a directive sbatch would read otherwise than as
// an option a member gives it, or that gives a setting a value it can't
// hold, as --nodes=2-4 or --time=UNLIMITED, or that sbatch won't take
// beside another, as --oversubscribe beside exclusive,
// scheduler_directive_refused:
// the environment can't be used, rather than a parameter, or a directive,
// of it left out. The settings it returns decode through the backend's
// (Scheduler.Settings), as groups.yaml's do.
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
	var lines []directiveLine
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
			// Blank is left out, as an account or a QoS is.
			if s, isText := v.(string); !isText || strings.TrimSpace(s) != "" {
				settings["cpus-per-task"], err = paramCount(v, key, invalid)
			}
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
			lines, err = schedulerDirectives(member, v, invalid)
		default:
			err = invalid(key, "unknown")
		}
		if err != nil {
			return nil, err
		}
	}
	// The environment's directives win over its parameters, as the
	// platform's script gives them after the options of its parameters.
	directives, err := foldDirectives(member, lines, settings, &ntasks, invalid)
	if err != nil {
		return nil, err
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

// decimalPattern is a number written as text, as a count may be: digits,
// with a fraction or not, as 2 or 2.0.
var decimalPattern = regexp.MustCompile(`^\+?[0-9]+(\.[0-9]*)?$`)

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
		// As the number it writes: 2, or 2.0.
		text := strings.TrimSpace(v)
		f, err := strconv.ParseFloat(text, 64)
		if err != nil || !decimalPattern.MatchString(text) {
			return 0, invalid(key, "value")
		}
		n = f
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

// paramBool reads a boolean as format 1 reads one (plan.ParseBool): true
// or false, text strconv.ParseBool reads, or a number, true unless 0.
func paramBool(v any, key string, invalid func(key, reason string) error) (bool, error) {
	b, ok := plan.ParseBool(v)
	switch {
	case ok:
		return b, nil
	case isText(v):
		return false, invalid(key, "value")
	}
	return false, invalid(key, "type")
}

// isText reports whether v is text.
func isText(v any) bool {
	_, ok := v.(string)
	return ok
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

// A directiveLine is a #SBATCH line of an environment's
// schedulerDirectives: its options, as text, and as sbatch reads them.
type directiveLine struct {
	text string
	args []sbatchArg
}

// schedulerDirectives reads an environment's schedulerDirectives, v: text
// of at most maxSchedulerDirectives bytes, each line of which that isn't
// empty, or spaces, starts with #, after spaces or not. Each line that
// starts with #SBATCH holds options, up to a #, even within one, where
// sbatch stops reading the line (TestLiveScriptDirectives), each split on
// spaces and tabs as sbatch splits them, read as getopt_long reads them
// (readDirective): they are a line of at most maxDirectiveLen bytes. Every
// other line is a comment, but one that starts with #SBATCH after spaces,
// which sbatch reads as a comment, and the platform's script may give
// without them. Of that, of what a directive can't hold, a quote or a
// backslash, which sbatch reads as a shell does, it is
// member_setting_invalid, rather than read otherwise than sbatch would;
// and of an argument getopt_long would refuse, or take for the script,
// scheduler_directive_refused.
func schedulerDirectives(member string, v any, invalid func(key, reason string) error) ([]directiveLine, error) {
	const key = "schedulerDirectives"
	text, ok := v.(string)
	if !ok {
		return nil, invalid(key, "type")
	}
	if len(text) > maxSchedulerDirectives {
		return nil, invalid(key, "value")
	}
	var out []directiveLine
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
		args, err := readDirective(member, d)
		if err != nil {
			return nil, err
		}
		out = append(out, directiveLine{d, args})
	}
	return out, nil
}

// foldDirectives returns the member's directives of an environment's
// #SBATCH lines, but for the options that set what its parameters, or the
// member's settings, set, whose values it sets in settings, and in ntasks,
// in place of theirs, the last of several winning, as sbatch takes the
// environment's directives, which the platform's script gives after the
// options of its parameters: --ntasks; --cpus-per-task, as cpus-per-task,
// beside which Meridian's own rules hold, as of --cpus-per-gpu; --time,
// as Slurm's --time forms are read (paramWalltime), as walltime; --nodes;
// --account, --qos, --reservation and --partition; --exclusive, of no
// value or of exclusive, as exclusive, or of oversubscribe, as
// oversubscribe; and --oversubscribe, as oversubscribe. A value of one
// that the setting can't hold, as a range of nodes, a time of no limit, or
// --exclusive=user, is scheduler_directive_refused, of reason value,
// rather than left out. sbatch won't take --oversubscribe beside an
// --exclusive of any value, whichever comes last (TestLiveExclusive), of
// which the platform's script gives one where exclusive is true: such an
// environment's --oversubscribe is scheduler_directive_refused, of reason
// oversubscribe, as the platform's own job is refused, rather than a job
// submitted that sbatch would refuse. Every other option is a directive's,
// as a groups.yaml member's, refused where one would be
// (sbatchArg.refusal): a line whose options are all kept is its own text,
// and one of which some were taken, those that are left, in their long
// forms. Of more directives than a member gives, it is
// member_setting_invalid.
func foldDirectives(member string, lines []directiveLine, settings map[string]any, ntasks *int, invalid func(key, reason string) error) ([]string, error) {
	f := &folding{settings: settings, ntasks: ntasks, exclusiveGiven: settings["exclusive"] == true}
	var out []string
	for _, line := range lines {
		var kept []string
		for _, a := range line.args {
			folded, ok := f.fold(a, line.text)
			if !ok {
				return nil, refuseDirective(member, line.text, "--"+a.name, refusedValue)
			}
			if folded {
				continue
			}
			if reason := a.refusal(); reason != "" {
				return nil, refuseDirective(member, line.text, "--"+a.name, reason)
			}
			kept = append(kept, a.String())
		}
		switch {
		case len(kept) == len(line.args):
			out = append(out, line.text)
		case len(kept) > 0:
			d := strings.Join(kept, " ")
			if !validDirective(d) {
				return nil, invalid("schedulerDirectives", "value")
			}
			out = append(out, d)
		}
	}
	if f.oversubscribedBy != "" && f.exclusiveGiven {
		return nil, refuseDirective(member, f.oversubscribedBy, "--oversubscribe", refusedOversubscribe)
	}
	// One of the member's directives is ntasks's.
	if len(out) > maxDirectives-1 {
		return nil, invalid("schedulerDirectives", "value")
	}
	return out, nil
}

// folding is what an environment's directives have set, as sbatch keeps
// it: the member's settings; its tasks; whether an --exclusive was given,
// as the platform's script gives one where exclusive is true; and the
// directive that gave --oversubscribe, if any, which sbatch won't take
// beside it.
type folding struct {
	settings         map[string]any
	ntasks           *int
	exclusiveGiven   bool
	oversubscribedBy string
}

// fold sets what a, an option of the environment's directive d, sets of
// the member's settings, or of its tasks, where it sets one, and reports
// whether it does, and whether its value is one the setting can hold.
// exclusive and oversubscribe are, as sbatch's sharing, one setting of
// three values: whole nodes (--exclusive), shared CPUs (--oversubscribe,
// or --exclusive=oversubscribe), or the partition's default (neither).
func (f *folding) fold(a sbatchArg, d string) (folded, ok bool) {
	// Every option folded but exclusive and oversubscribe takes a value.
	value := ""
	if a.value != nil {
		value = *a.value
	}
	var err error
	none := func(string, string) error { return errValue }
	switch a.name {
	case "ntasks":
		*f.ntasks, err = paramCount(value, a.name, none)
	case "cpus-per-task", "nodes":
		f.settings[a.name], err = paramCount(value, a.name, none)
	case "time":
		f.settings["walltime"], err = paramWalltime(value, none)
	case "account", "qos", "reservation", "partition":
		if value == "" || !namePattern.MatchString(value) {
			err = errValue
		}
		f.settings[a.name] = value
	case "exclusive":
		f.exclusiveGiven = true
		switch {
		case a.value == nil, strings.EqualFold(value, "exclusive"):
			f.settings["exclusive"], f.settings["oversubscribe"] = true, false
		case strings.EqualFold(value, "oversubscribe"):
			f.settings["exclusive"], f.settings["oversubscribe"] = false, true
		default:
			err = errValue
		}
	case "oversubscribe":
		f.settings["exclusive"], f.settings["oversubscribe"] = false, true
		f.oversubscribedBy = d
	default:
		return false, true
	}
	return true, err == nil
}

// errValue is a folded option's value that its setting can't hold.
var errValue = errors.New("slurm: a value the setting can't hold")
