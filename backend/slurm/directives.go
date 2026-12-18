package slurm

import (
	"slices"
	"strings"
	"unicode"

	"github.com/parallelworks/meridian/backend/batch"
	"github.com/parallelworks/meridian/problems"
)

// maxDirectives is the most directives a member gives, and
// maxDirectiveLen the longest one, in bytes.
const (
	maxDirectives   = 64
	maxDirectiveLen = 1 << 10
)

// An argKind is whether an option of sbatch's takes a value, as
// getopt_long's has_arg says.
type argKind int

const (
	noArg argKind = iota
	requiredArg
	optionalArg
)

// An sbatchOption is one of sbatch's long options: whether it takes a
// value, its short form, or 0 for none, why a directive can't give it,
// as scheduler_directive_refused's reason says it, or "" where it can,
// and the resources of a job's resources: it sets, which a job that
// declares one of them conflicts with (scheduler_directive_conflict); and
// prints, where a value of it has sbatch print help in place of
// submitting the job, which is refused for output.
type sbatchOption struct {
	arg     argKind
	short   byte
	refused string
	sets    []string
	prints  func(value string) bool
}

// The reasons a directive is refused for, as scheduler_directive_refused
// says them, but for those that name the member's setting.
const (
	refusedUnknown     = "unknown"
	refusedAmbiguous   = "ambiguous"
	refusedArgument    = "argument"
	refusedOperand     = "operand"
	refusedEnd         = "end"
	refusedRelease     = "release"
	refusedMeridian    = "meridian"
	refusedOutput      = "output"
	refusedEnvironment = "environment"
	refusedIsolation   = "isolation"
	// refusedValue is an option of a scheduler environment's directive
	// that sets what one of the member's settings does, to a value the
	// setting can't hold (SettingsFromParams).
	refusedValue = "value"
	// refusedOversubscribe is a scheduler environment's --oversubscribe
	// beside an --exclusive, of its exclusive or of another of its
	// directives, which sbatch won't take together (SettingsFromParams).
	refusedOversubscribe = "oversubscribe"
	// The reasons of a line of a scheduler environment's
	// schedulerDirectives that can't be a member's directive
	// (SettingsFromParams): a #SBATCH or #SLURM line after spaces, which
	// sbatch reads as a comment; a line that is no comment, which a
	// platform's script would run; an argument with a quote or a
	// backslash in it, as sbatch reads them, or with a space; a control
	// character; a line longer than a directive may be; one sbatch can't
	// read, of a quote it doesn't end, or an argument that starts with :;
	// and one that starts another component of a heterogeneous job.
	refusedIndented = "indented"
	refusedCommand  = "command"
	refusedQuote    = "quote"
	refusedSpace    = "space"
	refusedControl  = "control"
	refusedLong     = "long"
	refusedSyntax   = "syntax"
	refusedHetjob   = "hetjob"
	// refusedPBS is a #PBS or #BSUB line of a scheduler environment's
	// schedulerDirectives, which sbatch reads as its own options.
	refusedPBS = "pbs"
)

var (
	setsCPU    = []string{"cpu"}
	setsMemory = []string{"memory"}
	setsGPU    = []string{"gpu"}
	setsCPUGPU = []string{"cpu", "gpu"}
)

// sbatchOptions are sbatch's long options, as getopt_long takes them:
// those of Slurm's src/common/slurm_opt.c, common_options[], that sbatch
// takes (their set_func or set_func_sbatch), at the tags slurm-21-08-5-1,
// slurm-22-05-11-1, slurm-23-02-7-1, slurm-23-11-4-1, slurm-24-05-8-1
// and slurm-24-11-5-1, which are what the releases Meridian supports,
// 21.08 to 24.11, have. Each has the same value and short form in every
// one of them; some are in only some: prefer from 22.05, autocomplete,
// container-id, extra and tres-per-task from 23.02, tres-bind from 23.11,
// resv-ports, segment and stepmgr from 24.05, oom-kill-step from 24.11;
// power until 23.11, export-file but in 23.11. The table is the sources';
// the captured --help and --usage of 21.08, 23.11 and 24.11 list none
// that isn't here (17a, 17b), but fewer, as they hide some, and 24.11's
// lists power, which its sbatch doesn't take; 17c–17e show how sbatch
// refuses what it doesn't take.
//
// A directive refused:
//
//   - meridian: what Meridian sets, and what would break how it runs a
//     job: one job of the attempt's, never requeued, never held, of its
//     name, in its submission's directory, writing its output there, on
//     the cluster the commands reach, of the walltime the member and the
//     job's timeout: say, signalled only as Slurm signals it at its end,
//     as the user, submitted at once, of the script Meridian writes, and
//     read as --parsable prints it. signal would send meridian batch a
//     signal that kills it; cluster is clusters' other name; bbf inserts
//     a file of the login node's into the job's script, as wrap makes
//     one.
//   - output: what keeps sbatch from submitting the job (help, usage,
//     version, autocomplete, and the values of gres, mem-bind and hint
//     that print help: gres's help or list, in any case, has sbatch print
//     its help and exit 0, and mem-bind's and hint's help have it print
//     theirs and fail, in each release, of the options whose values were
//     tried), or changes what it prints, which Meridian reads: quiet keeps
//     --parsable's ID and --test-only's estimate from being printed, and
//     verbose adds lines of its own (18u, 18v, 19a, 19b).
//   - environment: what changes the job's environment: any --export but
//     ALL, and export-file, copies sbatch's SLURM_ variables, a token
//     among them, into the job (testdata's *-auth), and get-user-env reads
//     the user's login environment in its place.
//   - isolation: what changes what the job runs in, or its security
//     context: container, container-id and context. A member's jobs run on
//     the host, as the user, and a member never gets other isolation than
//     it names.
//   - release: extra, which 21.08 and 22.05, which don't have it, read as
//     the start of extra-node-info: given whole, as Submit gives an option,
//     it would set the nodes' sockets, cores and threads there.
//   - the member's setting: partition, account, qos, reservation, nodes,
//     and exclusive, its opposite, oversubscribe, and core-spec and
//     thread-spec, which make a job exclusive, as sbatch's man page says:
//     what the member's settings give, which Meridian gives sbatch last,
//     and keys an estimate by. cpus-per-task, and cpus-per-gpu, which
//     sbatch won't take beside it, are refused only beside the member's
//     cpus-per-task (setsCPUsPerTask): without it, they serve the jobs
//     that don't declare their cpu.
//
// A directive sets a job's cpu, and conflicts with a job that declares
// it, where it sets what Meridian sets for it, the tasks of a node and
// the CPUs of a task (ntasks, ntasks-per-node, tasks-per-node,
// cpus-per-task, and tres-per-task, ntasks-per-gpu and ntasks-per-tres,
// which set tasks or CPUs by GPU), or what sbatch won't take beside them
// (cpus-per-gpu, beside cpus-per-task), or what can give the job fewer
// CPUs (overcommit, of which older releases allocate one CPU a node).
// What only chooses nodes, or can only give the job more CPUs than it
// asks, passes: sbatch's _opt_verify derives a job's tasks from
// sockets-per-node, cores-per-socket, threads-per-core and
// extra-node-info, and hint, which sets threads-per-core and
// ntasks-per-core, only where ntasks-per-node isn't set, which Meridian
// sets with a job's cpu; ntasks-per-core and ntasks-per-socket bound the
// tasks of a core and a socket, of which there is one; and mincpus is the
// least a node gives the job.
//
// nodelist, nodefile and distribution=arbitrary name the nodes a job
// gets, and so how many, where the member's nodes doesn't say, as sbatch
// takes them: kept, since they say what the member means, which nodes.
//
// Of the rest, some are kept that the reader may wonder at: deadline,
// which removes a job that can't end by then, as Slurm's DEADLINE, which
// the driver reads as a timeout, before or after its first step; begin,
// which Slurm's estimate, and so placement, takes into account; no-kill,
// which keeps a job running on its other nodes when one fails, while its
// first, where meridian batch runs, is up; kill-on-invalid-dep, which
// does nothing without a dependency, which is refused; propagate, which
// sets the job's resource limits as sbatch's are; and batch, the
// features of the node the job's script runs on.
var sbatchOptions = map[string]sbatchOption{
	"account":             {arg: requiredArg, short: 'A', refused: "account"},
	"acctg-freq":          {arg: requiredArg},
	"array":               {arg: requiredArg, short: 'a', refused: refusedMeridian},
	"autocomplete":        {arg: requiredArg, refused: refusedOutput},
	"batch":               {arg: requiredArg},
	"bb":                  {arg: requiredArg},
	"bbf":                 {arg: requiredArg, refused: refusedMeridian},
	"begin":               {arg: requiredArg, short: 'b'},
	"chdir":               {arg: requiredArg, short: 'D', refused: refusedMeridian},
	"cluster":             {arg: requiredArg, refused: refusedMeridian},
	"cluster-constraint":  {arg: requiredArg},
	"clusters":            {arg: requiredArg, short: 'M', refused: refusedMeridian},
	"comment":             {arg: requiredArg},
	"constraint":          {arg: requiredArg, short: 'C'},
	"container":           {arg: requiredArg, refused: refusedIsolation},
	"container-id":        {arg: requiredArg, refused: refusedIsolation},
	"context":             {arg: requiredArg, refused: refusedIsolation},
	"contiguous":          {arg: noArg},
	"core-spec":           {arg: requiredArg, short: 'S', refused: "exclusive"},
	"cores-per-socket":    {arg: requiredArg},
	"cpu-freq":            {arg: requiredArg},
	"cpus-per-gpu":        {arg: requiredArg, sets: setsCPU},
	"cpus-per-task":       {arg: requiredArg, short: 'c', sets: setsCPU},
	"deadline":            {arg: requiredArg},
	"delay-boot":          {arg: requiredArg},
	"dependency":          {arg: requiredArg, short: 'd', refused: refusedMeridian},
	"distribution":        {arg: requiredArg, short: 'm'},
	"error":               {arg: requiredArg, short: 'e', refused: refusedMeridian},
	"exclude":             {arg: requiredArg, short: 'x'},
	"exclusive":           {arg: optionalArg, refused: "exclusive"},
	"export":              {arg: requiredArg, refused: refusedEnvironment},
	"export-file":         {arg: requiredArg, refused: refusedEnvironment},
	"extra":               {arg: requiredArg, refused: refusedRelease},
	"extra-node-info":     {arg: requiredArg, short: 'B'},
	"get-user-env":        {arg: optionalArg, refused: refusedEnvironment},
	"gid":                 {arg: requiredArg, refused: refusedMeridian},
	"gpu-bind":            {arg: requiredArg},
	"gpu-freq":            {arg: requiredArg},
	"gpus":                {arg: requiredArg, short: 'G', sets: setsGPU},
	"gpus-per-node":       {arg: requiredArg, sets: setsGPU},
	"gpus-per-socket":     {arg: requiredArg, sets: setsGPU},
	"gpus-per-task":       {arg: requiredArg, sets: setsGPU},
	"gres":                {arg: requiredArg, sets: setsGPU, prints: printsGres},
	"gres-flags":          {arg: requiredArg},
	"help":                {arg: noArg, short: 'h', refused: refusedOutput},
	"hint":                {arg: requiredArg, prints: printsHelp},
	"hold":                {arg: noArg, short: 'H', refused: refusedMeridian},
	"ignore-pbs":          {arg: noArg},
	"input":               {arg: requiredArg, short: 'i', refused: refusedMeridian},
	"job-name":            {arg: requiredArg, short: 'J', refused: refusedMeridian},
	"kill-on-invalid-dep": {arg: requiredArg},
	"licenses":            {arg: requiredArg, short: 'L'},
	"mail-type":           {arg: requiredArg},
	"mail-user":           {arg: requiredArg},
	"mcs-label":           {arg: requiredArg},
	"mem":                 {arg: requiredArg, sets: setsMemory},
	"mem-bind":            {arg: requiredArg, prints: printsHelp},
	"mem-per-cpu":         {arg: requiredArg, sets: setsMemory},
	"mem-per-gpu":         {arg: requiredArg, sets: setsMemory},
	"mincpus":             {arg: requiredArg},
	"network":             {arg: requiredArg},
	"nice":                {arg: optionalArg},
	"no-kill":             {arg: optionalArg, short: 'k'},
	"no-requeue":          {arg: noArg, refused: refusedMeridian},
	"nodefile":            {arg: requiredArg, short: 'F'},
	"nodelist":            {arg: requiredArg, short: 'w'},
	"nodes":               {arg: requiredArg, short: 'N', refused: "nodes"},
	"ntasks":              {arg: requiredArg, short: 'n', sets: setsCPU},
	"ntasks-per-core":     {arg: requiredArg},
	"ntasks-per-gpu":      {arg: requiredArg, sets: setsCPUGPU},
	"ntasks-per-node":     {arg: requiredArg, sets: setsCPU},
	"ntasks-per-socket":   {arg: requiredArg},
	"ntasks-per-tres":     {arg: requiredArg, sets: setsCPUGPU},
	"oom-kill-step":       {arg: optionalArg},
	"open-mode":           {arg: requiredArg, refused: refusedMeridian},
	"output":              {arg: requiredArg, short: 'o', refused: refusedMeridian},
	// Older releases allocate one CPU a node to an overcommitted job,
	// whatever it asks.
	"overcommit":       {arg: noArg, short: 'O', sets: setsCPU},
	"oversubscribe":    {arg: noArg, short: 's', refused: "exclusive"},
	"parsable":         {arg: noArg, refused: refusedMeridian},
	"partition":        {arg: requiredArg, short: 'p', refused: "partition"},
	"power":            {arg: requiredArg},
	"prefer":           {arg: requiredArg},
	"priority":         {arg: requiredArg},
	"profile":          {arg: requiredArg},
	"propagate":        {arg: optionalArg},
	"qos":              {arg: requiredArg, short: 'q', refused: "qos"},
	"quiet":            {arg: noArg, short: 'Q', refused: refusedOutput},
	"reboot":           {arg: noArg},
	"requeue":          {arg: noArg, refused: refusedMeridian},
	"reservation":      {arg: requiredArg, refused: "reservation"},
	"resv-ports":       {arg: optionalArg},
	"segment":          {arg: requiredArg},
	"signal":           {arg: requiredArg, refused: refusedMeridian},
	"sockets-per-node": {arg: requiredArg},
	"spread-job":       {arg: noArg},
	"stepmgr":          {arg: noArg},
	"switches":         {arg: requiredArg},
	"tasks-per-node":   {arg: requiredArg, sets: setsCPU},
	"test-only":        {arg: noArg, refused: refusedMeridian},
	"thread-spec":      {arg: requiredArg, refused: "exclusive"},
	"threads-per-core": {arg: requiredArg},
	"time":             {arg: requiredArg, short: 't', refused: refusedMeridian},
	"time-min":         {arg: requiredArg, refused: refusedMeridian},
	"tmp":              {arg: requiredArg},
	"tres-bind":        {arg: requiredArg},
	"tres-per-task":    {arg: requiredArg, sets: setsCPUGPU},
	"uid":              {arg: requiredArg, refused: refusedMeridian},
	"usage":            {arg: noArg, refused: refusedOutput},
	"use-min-nodes":    {arg: noArg},
	"verbose":          {arg: noArg, short: 'v', refused: refusedOutput},
	"version":          {arg: noArg, short: 'V', refused: refusedOutput},
	"wait":             {arg: noArg, short: 'W', refused: refusedMeridian},
	"wait-all-nodes":   {arg: requiredArg},
	"wckey":            {arg: requiredArg},
	"wrap":             {arg: requiredArg, refused: refusedMeridian},
}

// printsGres reports whether a gres value has sbatch print its help and
// exit 0, as Slurm's arg_set_gres does of help or list, in any case.
func printsGres(v string) bool { return strings.EqualFold(v, "help") || strings.EqualFold(v, "list") }

// printsHelp reports whether a value of mem-bind or hint has sbatch print
// its help, of which any with help in it, in any case, is taken for one,
// as Slurm's own parsers of a list of them take a token of it.
func printsHelp(v string) bool { return strings.Contains(strings.ToLower(v), "help") }

// sbatchShort are sbatch's short options' long names, by their short
// form.
var sbatchShort = func() map[byte]string {
	m := map[byte]string{}
	for name, o := range sbatchOptions {
		if o.short != 0 {
			m[o.short] = name
		}
	}
	return m
}()

// validDirective reports whether d can be a directive's text: at most
// maxDirectiveLen bytes of UTF-8, with no control character, nor a quote
// or a backslash, which a reader would take for a shell's, though none
// reads them so, and not only spaces.
func validDirective(d string) bool {
	return len(d) <= maxDirectiveLen && strings.Trim(d, " ") != "" &&
		!strings.ContainsFunc(d, func(r rune) bool {
			return unicode.IsControl(r) || r == unicode.ReplacementChar || strings.ContainsRune(`'"\`, r)
		})
}

// parseDirective reads the directive d of member as sbatch's getopt_long
// would read its arguments, split on spaces (readDirective). It returns
// the directive with the arguments that give sbatch the same options, each
// in its long form with its value after =, so that sbatch reads each as it
// was read here, whatever its release; or scheduler_directive_refused, for
// the first argument that can't be one (sbatchOptions).
func parseDirective(member, d string) (batch.Directive, error) {
	dir := batch.Directive{Text: d}
	args, err := readDirective(member, d)
	if err != nil {
		return dir, err
	}
	for _, a := range args {
		if reason := a.refusal(); reason != "" {
			return dir, refuseDirective(member, d, "--"+a.name, reason)
		}
		dir.Args = append(dir.Args, a.String())
		for _, r := range sbatchOptions[a.name].sets {
			if !slices.Contains(dir.Sets, r) {
				dir.Sets = append(dir.Sets, r)
			}
		}
	}
	return dir, nil
}

// An sbatchArg is one of sbatch's options as a directive gives it: its
// long name, and its value, or nil for none.
type sbatchArg struct {
	name  string
	value *string
}

// String is a in its long form, with its value after =.
func (a sbatchArg) String() string {
	if a.value == nil {
		return "--" + a.name
	}
	return "--" + a.name + "=" + *a.value
}

// refusal returns why a member's directive can't give a, as
// scheduler_directive_refused's reason says it, or "" where it can.
func (a sbatchArg) refusal() string {
	opt := sbatchOptions[a.name]
	if opt.refused != "" {
		return opt.refused
	}
	if opt.prints != nil && a.value != nil && opt.prints(*a.value) {
		return refusedOutput
	}
	return ""
}

// refuseDirective returns scheduler_directive_refused of the directive d
// of member, for its option, for reason.
func refuseDirective(member, d, option, reason string) error {
	return problems.SchedulerDirectiveRefused.Problem(problems.Params{"member": member, "directive": batch.Said(d), "option": batch.Said(option), "reason": reason})
}

// readDirective reads the directive d of member as sbatch's getopt_long
// would read its arguments, split on spaces (readArgs).
func readDirective(member, d string) ([]sbatchArg, error) {
	return readArgs(member, d, strings.FieldsFunc(d, func(r rune) bool { return r == ' ' }))
}

// readArgs reads args, the arguments of the directive d of member, which
// its problems name, as sbatch's getopt_long would: each an option in its long
// form, or a start of one's name that is no other's, with its value after
// = or as the next argument; or short ones, with a value after them or
// as the next argument, or several that take none together, as -Hv. It
// returns the options, in order; or scheduler_directive_refused, for the
// first argument getopt_long would refuse, or take for the script. Which
// of the options a member can give, it leaves to its caller.
func readArgs(member, d string, args []string) ([]sbatchArg, error) {
	refuse := func(option, reason string) error { return refuseDirective(member, d, option, reason) }
	var opts []sbatchArg
	for i := 0; i < len(args); i++ {
		arg := args[i]
		// The value of an option that takes one, as getopt_long takes it:
		// what follows it, or else the next argument, whatever it is.
		value := func(rest string, attached bool) (*string, bool) {
			switch {
			case attached:
				return &rest, true
			case i+1 < len(args):
				i++
				return &args[i], true
			}
			return nil, false
		}
		switch {
		case arg == "--":
			// sbatch takes the argument after --, of the directive's or of
			// Meridian's own, as its script, and the rest as its arguments.
			return nil, refuse(arg, refusedEnd)
		case arg == "-" || !strings.HasPrefix(arg, "-"):
			// sbatch takes the first argument that isn't an option as its
			// script, and the rest as its arguments.
			return nil, refuse(arg, refusedOperand)
		case strings.HasPrefix(arg, "--"):
			name, v, eq := strings.Cut(arg[2:], "=")
			full, reason := resolve(name)
			if reason != "" {
				return nil, refuse("--"+name, reason)
			}
			o := sbatchArg{name: full}
			switch sbatchOptions[full].arg {
			case noArg:
				if eq {
					return nil, refuse("--"+full, refusedArgument)
				}
			case requiredArg:
				var ok bool
				if o.value, ok = value(v, eq); !ok {
					return nil, refuse("--"+full, refusedArgument)
				}
			case optionalArg:
				if eq {
					o.value = &v
				}
			}
			opts = append(opts, o)
		default:
			// Short options, each of a byte, as -Hv, the last of which can
			// take a value: what follows it, or else, for one that needs
			// one, the next argument.
			letters := arg[1:]
			for j := 0; j < len(letters); j++ {
				full, ok := sbatchShort[letters[j]]
				if !ok {
					return nil, refuse("-"+letters[j:j+1], refusedUnknown)
				}
				o, rest := sbatchArg{name: full}, letters[j+1:]
				switch sbatchOptions[full].arg {
				case requiredArg:
					if o.value, ok = value(rest, rest != ""); !ok {
						return nil, refuse("--"+full, refusedArgument)
					}
					j = len(letters)
				case optionalArg:
					if rest != "" {
						o.value, j = &rest, len(letters)
					}
				}
				opts = append(opts, o)
			}
		}
	}
	return opts, nil
}

// resolve returns the option of sbatch's that name names, as getopt_long
// takes it: the option of that name, or else the one option whose name
// starts so; or why there is none, unknown or ambiguous.
func resolve(name string) (string, string) {
	if name == "" {
		return "", refusedUnknown
	}
	if _, ok := sbatchOptions[name]; ok {
		return name, ""
	}
	found := ""
	for n := range sbatchOptions {
		if strings.HasPrefix(n, name) {
			if found != "" {
				return "", refusedAmbiguous
			}
			found = n
		}
	}
	if found == "" {
		return "", refusedUnknown
	}
	return found, ""
}
