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
// declares one of them conflicts with (scheduler_directive_conflict).
type sbatchOption struct {
	arg     argKind
	short   byte
	refused string
	sets    []string
}

// The reasons a directive is refused for, as scheduler_directive_refused
// says them, but for those that name the member's setting.
const (
	refusedUnknown     = "unknown"
	refusedAmbiguous   = "ambiguous"
	refusedArgument    = "argument"
	refusedOperand     = "operand"
	refusedRelease     = "release"
	refusedMeridian    = "meridian"
	refusedOutput      = "output"
	refusedEnvironment = "environment"
	refusedIsolation   = "isolation"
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
// power until 23.11, export-file but in 23.11. Each release's sbatch was
// asked of every name and short form, and takes them as here (testdata's
// 17c–17e show how it refuses the rest); sbatch --help lists fewer, as
// it hides some, and 24.11's lists power, which it doesn't take (17a).
//
// A directive refused:
//
//   - meridian: what Meridian sets, and what would break how it runs a
//     job: one job of the attempt's, never requeued, never held, of its
//     name, in its submission's directory, writing its output there, on
//     the cluster the commands reach, of the walltime the member and the
//     job's timeout: say, signalled only as Slurm signals it at its end,
//     as the user, submitted at once, and read as --parsable prints it.
//     signal would send meridian batch a signal that kills it; cluster is
//     clusters' other name.
//   - output: what keeps sbatch from submitting the job (help, usage,
//     version, autocomplete), or changes what it prints, which Meridian
//     reads: quiet keeps --parsable's ID and --test-only's estimate from
//     being printed, and verbose adds lines of its own (18u, 18v, 19a,
//     19b).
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
//     and exclusive and its opposite, oversubscribe, which placement reads
//     as the member's settings.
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
	"bbf":                 {arg: requiredArg},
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
	"core-spec":           {arg: requiredArg, short: 'S'},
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
	"gres":                {arg: requiredArg, sets: setsGPU},
	"gres-flags":          {arg: requiredArg},
	"help":                {arg: noArg, short: 'h', refused: refusedOutput},
	"hint":                {arg: requiredArg},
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
	"mem-bind":            {arg: requiredArg},
	"mem-per-cpu":         {arg: requiredArg, sets: setsMemory},
	"mem-per-gpu":         {arg: requiredArg, sets: setsMemory},
	"mincpus":             {arg: requiredArg, sets: setsCPU},
	"network":             {arg: requiredArg},
	"nice":                {arg: optionalArg},
	"no-kill":             {arg: optionalArg, short: 'k'},
	"no-requeue":          {arg: noArg, refused: refusedMeridian},
	"nodefile":            {arg: requiredArg, short: 'F'},
	"nodelist":            {arg: requiredArg, short: 'w'},
	"nodes":               {arg: requiredArg, short: 'N', refused: "nodes"},
	"ntasks":              {arg: requiredArg, short: 'n', sets: setsCPU},
	"ntasks-per-core":     {arg: requiredArg, sets: setsCPU},
	"ntasks-per-gpu":      {arg: requiredArg, sets: setsCPUGPU},
	"ntasks-per-node":     {arg: requiredArg, sets: setsCPU},
	"ntasks-per-socket":   {arg: requiredArg, sets: setsCPU},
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
	"thread-spec":      {arg: requiredArg},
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
// would read its arguments, split on spaces: each an option in its long
// form, or a start of one's name that is no other's, with its value after
// = or as the next argument; or short ones, with a value after them or
// as the next argument, or several that take none together, as -Hv. It
// returns the directive with the arguments that give sbatch the same
// options, each in its long form with its value after =, so that sbatch
// reads each as it was read here, whatever its release; or
// scheduler_directive_refused, for the first argument that can't be one
// (sbatchOptions).
func parseDirective(member, d string) (batch.Directive, error) {
	dir := batch.Directive{Text: d}
	refuse := func(option, reason string) error {
		return problems.SchedulerDirectiveRefused.Problem(problems.Params{"member": member, "directive": batch.Said(d), "option": batch.Said(option), "reason": reason})
	}
	// What getopt_long would refuse, or take for the script, first, of
	// any of its arguments; then what a member can't give.
	type option struct {
		name  string
		value *string
	}
	var opts []option
	args := strings.FieldsFunc(d, func(r rune) bool { return r == ' ' })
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
		case arg == "-" || arg == "--" || !strings.HasPrefix(arg, "-"):
			// sbatch takes the first argument that isn't an option, or the
			// one after --, as its script, and the rest as its arguments.
			return dir, refuse(arg, refusedOperand)
		case strings.HasPrefix(arg, "--"):
			name, v, eq := strings.Cut(arg[2:], "=")
			full, reason := resolve(name)
			if reason != "" {
				return dir, refuse("--"+name, reason)
			}
			o := option{name: full}
			switch sbatchOptions[full].arg {
			case noArg:
				if eq {
					return dir, refuse("--"+full, refusedArgument)
				}
			case requiredArg:
				var ok bool
				if o.value, ok = value(v, eq); !ok {
					return dir, refuse("--"+full, refusedArgument)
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
					return dir, refuse("-"+letters[j:j+1], refusedUnknown)
				}
				o, rest := option{name: full}, letters[j+1:]
				switch sbatchOptions[full].arg {
				case requiredArg:
					if o.value, ok = value(rest, rest != ""); !ok {
						return dir, refuse("--"+full, refusedArgument)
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
	for _, o := range opts {
		opt := sbatchOptions[o.name]
		if opt.refused != "" {
			return dir, refuse("--"+o.name, opt.refused)
		}
		a := "--" + o.name
		if o.value != nil {
			a += "=" + *o.value
		}
		dir.Args = append(dir.Args, a)
		for _, r := range opt.sets {
			if !slices.Contains(dir.Sets, r) {
				dir.Sets = append(dir.Sets, r)
			}
		}
	}
	return dir, nil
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
