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
	"unicode"
	"unicode/utf8"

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
// the cluster's default, its own argument, never one of params, which
// refuses a partition among them as a key it doesn't take
// (member_setting_invalid, of reason unknown); and params are the run's
// params: merged over the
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
//     doesn't run beside either (scheduler_setting_conflict).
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
//     that isn't empty starts with #: each #SBATCH or #SLURM line's
//     arguments, as sbatch reads a script's, quotes and escapes removed,
//     up to an unquoted #, which starts a comment, are a directive, after
//     ntasks's; the other lines are comments, and dropped
//     (schedulerDirectives).
//
// The environment's directives win over its parameters, as the platform's
// own script gives them after the options of its parameters, which sbatch
// reads first (foldDirectives): an option that sets what a parameter, or
// one of the member's settings, sets, --ntasks, --cpus-per-task, --time,
// --nodes, --account, --qos, --reservation, --partition, --exclusive, and
// --oversubscribe, sets it in their place, the last of several winning,
// as of sbatch's options, each read as getopt_long reads it, a start of
// its name, a short form, and its value after = or as the next argument
// among it; but that --oversubscribe beside any --exclusive, which the
// platform's script gives where exclusive is true, is refused, as sbatch
// refuses the two from 23.11, on every release. Every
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

// A directiveLine is a #SBATCH or #SLURM line of an environment's
// schedulerDirectives: its arguments as sbatch reads them, joined by
// spaces, text, and read as getopt_long reads them, args; the line as it
// is written, after its magic word, said, which its problems name; and
// the magic word.
type directiveLine struct {
	text, said, magic string
	args              []sbatchArg
}

// The magic words that start a line of sbatch's options in a script, in
// every release from 21.08 to 24.11 (src/sbatch/opt.c, _opt_batch_script),
// which reads #SLURM as #SBATCH, but that it warns of it.
var magicWords = []string{"#SBATCH", "#SLURM"}

// schedulerDirectives reads an environment's schedulerDirectives, v, as
// sbatch reads a script's lines (_opt_batch_script and get_argument, of
// src/sbatch/opt.c, alike in every release from 21.08 to 24.11 but for a
// backslash before a space, below), as the platform's script gives them:
// text of at most maxSchedulerDirectives bytes, each line of which that
// isn't empty, or whitespace, starts with #. A line that starts with
// #SBATCH or #SLURM, at its first byte, holds arguments: split on
// whitespace, C's isspace's; a backslash taking the byte after it as it
// is, and a quote, " or ', grouping what is up to the next of it; an
// unquoted, unescaped # ending the line, even within an argument; and an
// argument that is none, as "" or a # alone, ending it too. A backslash
// before a space is read as 24.05 and later read it, a space within the
// argument, where 21.08 to 23.11 end the argument at the backslash, and read what
// is after the space as another: either way a line that holds it is
// refused, of reason space, or as a directive of an argument that isn't
// an option. Every other line that starts with # is a comment.
//
// What sbatch would read, a member's directive can't always carry: a line
// is scheduler_directive_refused, naming it, of a reason for each cause:
// indented, a #SBATCH or #SLURM after whitespace, which sbatch reads as a
// comment, and the platform's script may give without it; command, a
// line that isn't a comment, which the platform's script would run, and
// at which sbatch stops reading directives; control, a control character
// but whitespace; quote, an argument with a quote or a backslash in it,
// as sbatch reads them; space, an argument with whitespace in it, which
// a directive, split on spaces, can't hold; long, a line whose arguments
// are longer than a directive may be; syntax, a quote that isn't ended,
// or an argument that starts with :, which sbatch refuses; hetjob, a
// hetjob or packjob, which starts another component of a heterogeneous
// job; and the reasons getopt_long gives (readArgs). A #PBS or #BSUB
// line, which sbatch reads as its own options (xlate_batch_script), but
// where --ignore-pbs is given on any line, is scheduler_directive_refused,
// of reason pbs, or of indented, after whitespace, rather than dropped, as
// Meridian doesn't give sbatch the line: the first of them, once every
// line is read, as only then is --ignore-pbs known. Of more than
// maxSchedulerDirectives bytes, it is member_setting_invalid, of reason
// long.
//
// A line with \r\n's line break is read as with \n's, the \r being
// whitespace, though sbatch refuses a script of DOS line breaks: a
// platform's form gives text so, and its script writes the lines anew.
func schedulerDirectives(member string, v any, invalid func(key, reason string) error) ([]directiveLine, error) {
	const key = "schedulerDirectives"
	text, ok := v.(string)
	if !ok {
		return nil, invalid(key, "type")
	}
	if len(text) > maxSchedulerDirectives {
		return nil, invalid(key, "long")
	}
	var out []directiveLine
	// The first #PBS or #BSUB line, and why it is refused, which waits for
	// every line: a --ignore-pbs on any of them keeps sbatch from reading
	// such lines.
	var wrapper, wrapperMagic, wrapperReason string
	for line := range strings.Lines(text) {
		line = strings.TrimSuffix(line, "\n")
		trimmed := strings.TrimFunc(line, cSpace)
		if trimmed == "" {
			continue
		}
		if w := wrapperWord(trimmed); w != "" {
			if wrapper == "" {
				wrapper, wrapperMagic, wrapperReason = trimmed, w, refusedPBS
				if !strings.HasPrefix(line, w) {
					wrapperReason = refusedIndented
				}
			}
			continue
		}
		magic, rest, found := "", "", false
		for _, w := range magicWords {
			if rest, found = strings.CutPrefix(line, w); found {
				magic = w
				break
			}
		}
		if !found {
			switch {
			case !strings.HasPrefix(trimmed, "#"):
				return nil, refuseDirective(member, trimmed, firstWord(trimmed), refusedCommand)
			case slices.ContainsFunc(magicWords, func(w string) bool { return strings.HasPrefix(trimmed, w) }):
				return nil, refuseDirective(member, trimmed, firstWord(trimmed), refusedIndented)
			}
			continue
		}
		said := strings.TrimFunc(rest, cSpace)
		args, reason, option := scriptArgs(rest)
		switch {
		case reason != "":
		case slices.ContainsFunc(args, func(a string) bool {
			return strings.ContainsFunc(a, func(r rune) bool { return unicode.IsControl(r) || r == utf8.RuneError })
		}):
			reason, option = refusedControl, magic
		case len(strings.Join(args, " ")) > maxDirectiveLen:
			reason, option = refusedLong, magic
		}
		if reason != "" {
			return nil, refuseDirective(member, said, option, reason)
		}
		if len(args) == 0 {
			continue
		}
		opts, err := readArgs(member, said, args)
		if err != nil {
			return nil, err
		}
		out = append(out, directiveLine{text: strings.Join(args, " "), said: said, magic: magic, args: opts})
	}
	ignored := slices.ContainsFunc(out, func(l directiveLine) bool {
		return slices.ContainsFunc(l.args, func(a sbatchArg) bool { return a.name == "ignore-pbs" })
	})
	if wrapper != "" && !ignored {
		return nil, refuseDirective(member, wrapper, wrapperMagic, wrapperReason)
	}
	return out, nil
}

// The magic words of the batch systems whose script's lines sbatch reads
// as its own options, in every release from 21.08 to 24.11
// (src/sbatch/xlate.c, xlate_batch_script), but where --ignore-pbs is
// given: a line that starts with one, at its first byte, in this case, as
// #PBS -q gpu, which sbatch reads as --partition=gpu, after the #SBATCH
// lines, so that it wins.
var wrapperWords = []string{"#PBS", "#BSUB"}

// wrapperWord returns the magic word of wrapperWords that line, trimmed of
// whitespace, starts with, or "".
func wrapperWord(line string) string {
	for _, w := range wrapperWords {
		if strings.HasPrefix(line, w) {
			return w
		}
	}
	return ""
}

// cSpace reports whether r is whitespace as C's isspace says, in the C
// locale, as sbatch reads a script: never a space of Unicode's other than
// ASCII's.
func cSpace(r rune) bool { return strings.ContainsRune(" \t\n\v\f\r", r) }

// firstWord is the first word of a line, which its problem names.
func firstWord(line string) string {
	if i := strings.IndexFunc(line, cSpace); i >= 0 {
		return line[:i]
	}
	return line
}

// scriptArgs returns the arguments of a script's line, after its magic
// word, as sbatch's get_argument, of 24.11, reads them, one at a time,
// until one is none (a backslash before a space keeps the space, where
// 21.08 to 23.11 end the argument there, which schedulerDirectives
// refuses either way); or, of what a member's directive can't carry, why, and the
// argument, or the character, it is for (schedulerDirectives).
func scriptArgs(line string) (args []string, reason, option string) {
	i := 0
	for {
		for i < len(line) && cSpace(rune(line[i])) {
			i++
		}
		rest := line[i:]
		for _, sep := range []string{"hetjob", "packjob"} {
			if len(rest) >= len(sep) && strings.EqualFold(rest[:len(sep)], sep) && (len(rest) == len(sep) || cSpace(rune(rest[len(sep)]))) {
				return nil, refusedHetjob, rest[:len(sep)]
			}
		}
		if strings.HasPrefix(rest, ":") {
			return nil, refusedSyntax, ":"
		}
		var arg strings.Builder
		got, quoted, escaped := false, byte(0), false
	read:
		for ; i < len(line); i++ {
			c := line[i]
			switch {
			case escaped:
				escaped = false
			case c == '\\':
				escaped = true
				continue
			case quoted != 0:
				if c == quoted {
					quoted = 0
					continue
				}
			case c == '"' || c == '\'':
				quoted = c
				continue
			case cSpace(rune(c)), c == '#':
				break read
			}
			arg.WriteByte(c)
			got = true
		}
		if quoted != 0 {
			return nil, refusedSyntax, string(quoted)
		}
		if !got {
			return args, "", ""
		}
		a := arg.String()
		switch {
		case strings.ContainsFunc(a, cSpace):
			return nil, refusedSpace, a
		case strings.ContainsAny(a, `"'\`):
			// A quote or a backslash sbatch reads as it is, which a
			// directive can't hold.
			return nil, refusedQuote, a
		}
		args = append(args, a)
	}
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
// rather than left out. sbatch, from 23.11, won't take --oversubscribe
// beside an --exclusive of any value, whichever comes last
// (TestLiveExclusive; _validate_share_options, of 23.11 and 24.11, not of
// 21.08, 22.05 or 23.02, whose sbatch takes the last of the two), of which
// the platform's script gives one where exclusive is true: such an
// environment's --oversubscribe is scheduler_directive_refused, of reason
// oversubscribe, as the platform's own job is refused there, rather than
// a job submitted that sbatch would refuse. Meridian refuses it on every
// release: on 21.08 to 23.02 the platform's job runs oversubscribed where
// Meridian refuses it, a divergence the design says. Every other option is a directive's,
// as a groups.yaml member's, refused where one would be
// (sbatchArg.refusal), each naming the line as it is written: a line
// whose options are all kept is its arguments, as sbatch reads them, and
// one of which some were taken, those that are left, in their long forms.
// Of more directives than a member gives, it is member_setting_invalid, of
// reason many.
func foldDirectives(member string, lines []directiveLine, settings map[string]any, ntasks *int, invalid func(key, reason string) error) ([]string, error) {
	f := &folding{settings: settings, ntasks: ntasks, exclusiveGiven: settings["exclusive"] == true}
	var out []string
	for _, line := range lines {
		var kept []string
		for _, a := range line.args {
			folded, ok := f.fold(a, line.said)
			if !ok {
				return nil, refuseDirective(member, line.said, "--"+a.name, refusedValue)
			}
			if folded {
				continue
			}
			if reason := a.refusal(); reason != "" {
				return nil, refuseDirective(member, line.said, "--"+a.name, reason)
			}
			kept = append(kept, a.String())
		}
		switch {
		case len(kept) == len(line.args):
			out = append(out, line.text)
		case len(kept) > 0:
			// In their long forms, the options left can be longer than
			// the line.
			d := strings.Join(kept, " ")
			if !validDirective(d) {
				return nil, refuseDirective(member, line.said, line.magic, refusedLong)
			}
			out = append(out, d)
		}
	}
	if f.oversubscribedBy != "" && f.exclusiveGiven {
		return nil, refuseDirective(member, f.oversubscribedBy, "--oversubscribe", refusedOversubscribe)
	}
	// One of the member's directives is ntasks's.
	if len(out) > maxDirectives-1 {
		return nil, invalid("schedulerDirectives", "many")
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
		*f.ntasks, err = sbatchInt(value)
	case "cpus-per-task":
		f.settings[a.name], err = sbatchInt(value)
	case "nodes":
		f.settings[a.name], err = sbatchNodes(value)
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

// sbatchIntPattern is a whole number as strtol reads one, in base 10, to
// its end: digits, after a + or not.
var sbatchIntPattern = regexp.MustCompile(`^\+?[0-9]+$`)

// sbatchInt reads a count as sbatch's parse_int reads --ntasks and
// --cpus-per-task, alike from 21.08 to 24.11 (src/common/proc_args.c):
// strtol's whole number, and nothing after it, greater than 0 and less
// than INT_MAX. A parameter's count is read otherwise, as format 1 reads
// one (paramCount), as 2.0; but a directive's is sbatch's, which refuses
// it.
func sbatchInt(v string) (int, error) {
	if !sbatchIntPattern.MatchString(v) {
		return 0, errValue
	}
	n, err := strconv.ParseInt(v, 10, 64)
	if err != nil || n <= 0 || n >= math.MaxInt32 {
		return 0, errValue
	}
	return int(n), nil
}

// sbatchNodesPattern is a count of nodes as sbatch's str_to_nodes reads
// one: strtol's whole number, then a k or K, which multiplies it by 1024,
// and an m or M, which multiplies it by 1048576, or neither.
var sbatchNodesPattern = regexp.MustCompile(`^(\+?[0-9]+)([kK]?)([mM]?)$`)

// sbatchNodes reads a count of nodes as sbatch's verify_node_count reads
// --nodes, from 21.08 to 24.11 (src/common/proc_args.c), as one count, of
// at least 1, which the member's nodes can hold, and no more than
// INT_MAX: neither a range, as 2-4, nor 24.11's list, as 2,4, nor 0, which
// sbatch takes, but the setting can't hold.
func sbatchNodes(v string) (int, error) {
	m := sbatchNodesPattern.FindStringSubmatch(v)
	if m == nil {
		return 0, errValue
	}
	n, err := strconv.ParseInt(m[1], 10, 64)
	// Past INT_MAX before its multipliers, a count is none, whatever they
	// make of it, which, of 2^31 at most, can't wrap an int64.
	if err != nil || n > math.MaxInt32 {
		return 0, errValue
	}
	if m[2] != "" {
		n *= 1 << 10
	}
	if m[3] != "" {
		n *= 1 << 20
	}
	if n < 1 || n > math.MaxInt32 {
		return 0, errValue
	}
	return int(n), nil
}

// errValue is a folded option's value that its setting can't hold.
var errValue = errors.New("slurm: a value the setting can't hold")
