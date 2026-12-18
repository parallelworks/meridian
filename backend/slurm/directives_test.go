package slurm

import (
	"encoding/json/jsontext"
	"maps"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/parallelworks/meridian/internal/kindtest"
	"github.com/parallelworks/meridian/problems"
)

// wantOptions are each of sbatch's long options, as getopt_long takes
// them: whether it takes a value, none (n), one (r) or one after = alone
// (o), its short form, and what a directive that gives it is: pass, the
// resources of a job's resources: it sets, or refused: and why.
var wantOptions = []struct {
	name, arg string
	short     byte
	want      string
}{
	{"account", "r", 'A', "refused:account"},
	{"acctg-freq", "r", 0, "pass"},
	{"array", "r", 'a', "refused:meridian"},
	{"autocomplete", "r", 0, "refused:output"},
	{"batch", "r", 0, "pass"},
	{"bb", "r", 0, "pass"},
	{"bbf", "r", 0, "refused:meridian"},
	{"begin", "r", 'b', "pass"},
	{"chdir", "r", 'D', "refused:meridian"},
	{"cluster", "r", 0, "refused:meridian"},
	{"cluster-constraint", "r", 0, "pass"},
	{"clusters", "r", 'M', "refused:meridian"},
	{"comment", "r", 0, "pass"},
	{"constraint", "r", 'C', "pass"},
	{"container", "r", 0, "refused:isolation"},
	{"container-id", "r", 0, "refused:isolation"},
	{"context", "r", 0, "refused:isolation"},
	{"contiguous", "n", 0, "pass"},
	{"core-spec", "r", 'S', "refused:exclusive"},
	{"cores-per-socket", "r", 0, "pass"},
	{"cpu-freq", "r", 0, "pass"},
	{"cpus-per-gpu", "r", 0, "cpu"},
	{"cpus-per-task", "r", 'c', "cpu"},
	{"deadline", "r", 0, "pass"},
	{"delay-boot", "r", 0, "pass"},
	{"dependency", "r", 'd', "refused:meridian"},
	{"distribution", "r", 'm', "pass"},
	{"error", "r", 'e', "refused:meridian"},
	{"exclude", "r", 'x', "pass"},
	{"exclusive", "o", 0, "refused:exclusive"},
	{"export", "r", 0, "refused:environment"},
	{"export-file", "r", 0, "refused:environment"},
	{"extra", "r", 0, "refused:release"},
	{"extra-node-info", "r", 'B', "pass"},
	{"get-user-env", "o", 0, "refused:environment"},
	{"gid", "r", 0, "refused:meridian"},
	{"gpu-bind", "r", 0, "pass"},
	{"gpu-freq", "r", 0, "pass"},
	{"gpus", "r", 'G', "gpu"},
	{"gpus-per-node", "r", 0, "gpu"},
	{"gpus-per-socket", "r", 0, "gpu"},
	{"gpus-per-task", "r", 0, "gpu"},
	{"gres", "r", 0, "gpu"},
	{"gres-flags", "r", 0, "pass"},
	{"help", "n", 'h', "refused:output"},
	{"hint", "r", 0, "pass"},
	{"hold", "n", 'H', "refused:meridian"},
	{"ignore-pbs", "n", 0, "pass"},
	{"input", "r", 'i', "refused:meridian"},
	{"job-name", "r", 'J', "refused:meridian"},
	{"kill-on-invalid-dep", "r", 0, "pass"},
	{"licenses", "r", 'L', "pass"},
	{"mail-type", "r", 0, "pass"},
	{"mail-user", "r", 0, "pass"},
	{"mcs-label", "r", 0, "pass"},
	{"mem", "r", 0, "memory"},
	{"mem-bind", "r", 0, "pass"},
	{"mem-per-cpu", "r", 0, "memory"},
	{"mem-per-gpu", "r", 0, "memory"},
	{"mincpus", "r", 0, "pass"},
	{"network", "r", 0, "pass"},
	{"nice", "o", 0, "pass"},
	{"no-kill", "o", 'k', "pass"},
	{"no-requeue", "n", 0, "refused:meridian"},
	{"nodefile", "r", 'F', "pass"},
	{"nodelist", "r", 'w', "pass"},
	{"nodes", "r", 'N', "refused:nodes"},
	{"ntasks", "r", 'n', "cpu"},
	{"ntasks-per-core", "r", 0, "pass"},
	{"ntasks-per-gpu", "r", 0, "cpu,gpu"},
	{"ntasks-per-node", "r", 0, "cpu"},
	{"ntasks-per-socket", "r", 0, "pass"},
	{"ntasks-per-tres", "r", 0, "cpu,gpu"},
	{"oom-kill-step", "o", 0, "pass"},
	{"open-mode", "r", 0, "refused:meridian"},
	{"output", "r", 'o', "refused:meridian"},
	{"overcommit", "n", 'O', "cpu"},
	{"oversubscribe", "n", 's', "refused:exclusive"},
	{"parsable", "n", 0, "refused:meridian"},
	{"partition", "r", 'p', "refused:partition"},
	{"power", "r", 0, "pass"},
	{"prefer", "r", 0, "pass"},
	{"priority", "r", 0, "pass"},
	{"profile", "r", 0, "pass"},
	{"propagate", "o", 0, "pass"},
	{"qos", "r", 'q', "refused:qos"},
	{"quiet", "n", 'Q', "refused:output"},
	{"reboot", "n", 0, "pass"},
	{"requeue", "n", 0, "refused:meridian"},
	{"reservation", "r", 0, "refused:reservation"},
	{"resv-ports", "o", 0, "pass"},
	{"segment", "r", 0, "pass"},
	{"signal", "r", 0, "refused:meridian"},
	{"sockets-per-node", "r", 0, "pass"},
	{"spread-job", "n", 0, "pass"},
	{"stepmgr", "n", 0, "pass"},
	{"switches", "r", 0, "pass"},
	{"tasks-per-node", "r", 0, "cpu"},
	{"test-only", "n", 0, "refused:meridian"},
	{"thread-spec", "r", 0, "refused:exclusive"},
	{"threads-per-core", "r", 0, "pass"},
	{"time", "r", 't', "refused:meridian"},
	{"time-min", "r", 0, "refused:meridian"},
	{"tmp", "r", 0, "pass"},
	{"tres-bind", "r", 0, "pass"},
	{"tres-per-task", "r", 0, "cpu,gpu"},
	{"uid", "r", 0, "refused:meridian"},
	{"usage", "n", 0, "refused:output"},
	{"use-min-nodes", "n", 0, "pass"},
	{"verbose", "n", 'v', "refused:output"},
	{"version", "n", 'V', "refused:output"},
	{"wait", "n", 'W', "refused:meridian"},
	{"wait-all-nodes", "r", 0, "pass"},
	{"wckey", "r", 0, "pass"},
	{"wrap", "r", 0, "refused:meridian"},
}

// directiveOf returns what the directive d of the member m is: pass, the
// resources it sets, as cpu,gpu, or refused: and the reason, with the
// arguments it gives sbatch, and the option a refusal names.
func directiveOf(t *testing.T, d string) (what string, args []string, option string) {
	t.Helper()
	dir, err := parseDirective("m", d)
	if err != nil {
		got := kindtest.Want(t, err, problems.SchedulerDirectiveRefused)
		if got.Params["member"] != "m" || got.Params["directive"] != d {
			t.Errorf("%q: params %v", d, got.Params)
		}
		option, _ := got.Params["option"].(string)
		return "refused:" + got.Params["reason"].(string), nil, option
	}
	if dir.Text != d {
		t.Errorf("%q: the directive's text is %q", d, dir.Text)
	}
	if len(dir.Sets) == 0 {
		return "pass", dir.Args, ""
	}
	return strings.Join(dir.Sets, ","), dir.Args, ""
}

// TestDirectiveOptions checks each of sbatch's options as a directive gives
// it, in its long form and its short one: whether it passes, as itself in
// its long form, with its value after =; the resources it sets; or why it
// is refused; and that one that takes no value refuses one, one that
// needs one refuses none, and one that takes one only after = takes none
// from the next argument. Every option sbatch has is here.
func TestDirectiveOptions(t *testing.T) {
	t.Parallel()
	var names []string
	for _, o := range wantOptions {
		names = append(names, o.name)
		forms := map[string]string{"--" + o.name: "--" + o.name}
		if o.arg == "r" {
			forms = map[string]string{"--" + o.name + "=v": "--" + o.name + "=v", "--" + o.name + " v": "--" + o.name + "=v"}
		}
		if o.short != 0 {
			short := "-" + string(rune(o.short))
			if o.arg == "r" {
				forms[short+"v"], forms[short+" v"] = "--"+o.name+"=v", "--"+o.name+"=v"
			} else {
				forms[short] = "--" + o.name
			}
		}
		for d, arg := range forms {
			what, args, option := directiveOf(t, d)
			switch {
			case what != o.want:
				t.Errorf("%q is %s, want %s", d, what, o.want)
			case strings.HasPrefix(what, "refused:") && option != "--"+o.name:
				t.Errorf("%q is refused naming %q", d, option)
			case !strings.HasPrefix(what, "refused:") && !slices.Equal(args, []string{arg}):
				t.Errorf("%q gives sbatch %q, want %q", d, args, arg)
			}
		}
		// What getopt_long would refuse, or read as the script, is refused
		// first, whatever the option.
		switch o.arg {
		case "n":
			if what, _, _ := directiveOf(t, "--"+o.name+"=v"); what != "refused:argument" {
				t.Errorf("--%s=v is %s", o.name, what)
			}
		case "r":
			if what, _, _ := directiveOf(t, "--"+o.name); what != "refused:argument" {
				t.Errorf("--%s, without a value, is %s", o.name, what)
			}
		case "o":
			if what, _, option := directiveOf(t, "--"+o.name+" v"); what != "refused:operand" || option != "v" {
				t.Errorf("--%s v is %s, naming %q", o.name, what, option)
			}
			if what, args, _ := directiveOf(t, "--"+o.name+"=v"); what == "pass" && !slices.Equal(args, []string{"--" + o.name + "=v"}) {
				t.Errorf("--%s=v gives sbatch %q", o.name, args)
			}
		}
	}
	if got := slices.Sorted(maps.Keys(sbatchOptions)); !slices.Equal(got, names) {
		t.Errorf("sbatch's options are %q, and the test has %q", got, names)
	}
}

// TestDirectiveOptionsListed checks that each option each release's sbatch
// lists, in its --help and its --usage, is one of sbatchOptions.
func TestDirectiveOptionsListed(t *testing.T) {
	t.Parallel()
	option := regexp.MustCompile(`--[a-z][a-z0-9-]*`)
	for _, release := range releases {
		listed := 0
		for _, name := range []string{"17a-sbatch-help", "17b-sbatch-usage"} {
			data, err := os.ReadFile(filepath.Join("testdata", release, name+".stdout"))
			if err != nil {
				t.Fatal(err)
			}
			for _, o := range option.FindAllString(string(data), -1) {
				listed++
				if _, ok := sbatchOptions[o[2:]]; !ok {
					t.Errorf("%s %s lists %s, which isn't one of sbatch's options", release, name, o)
				}
			}
		}
		if listed < 100 {
			t.Errorf("%s lists only %d options", release, listed)
		}
	}
}

// TestDirectiveParse checks directives as getopt_long reads them: a start
// of an option's name that is no other's, or that is an option's whole
// name; short options, alone, with a value after them or as the next
// argument, or several together; several options in one directive; and
// an argument that isn't an option, or an option sbatch doesn't have, or
// can't tell from another, refused.
func TestDirectiveParse(t *testing.T) {
	t.Parallel()
	for d, want := range map[string][]string{
		"--comm=x":                    {"--comment=x"},
		"--constr x":                  {"--constraint=x"},
		"--lic=a:2":                   {"--licenses=a:2"},
		"--gres-f=enforce-binding":    {"--gres-flags=enforce-binding"},
		"--extra-n=2:4:1":             {"--extra-node-info=2:4:1"},
		"--comment=a=b":               {"--comment=a=b"},
		"--comment=":                  {"--comment="},
		"--comment --hold":            {"--comment=--hold"},
		"-C a100":                     {"--constraint=a100"},
		"-Ca100":                      {"--constraint=a100"},
		"-C=a100":                     {"--constraint==a100"},
		"-k":                          {"--no-kill"},
		"-koff":                       {"--no-kill=off"},
		"--comment=a  --constraint=b": {"--comment=a", "--constraint=b"},
		"  -w n1  ":                   {"--nodelist=n1"},
		"--nice":                      {"--nice"},
		"--nice=10":                   {"--nice=10"},
		"--mail-type=END,FAIL":        {"--mail-type=END,FAIL"},
		"--begin=now+1hour":           {"--begin=now+1hour"},
		"--hint=nomultithread":        {"--hint=nomultithread"},
		"--mem-bind=local":            {"--mem-bind=local"},
		"--constraint=help":           {"--constraint=help"},
	} {
		if what, args, _ := directiveOf(t, d); what != "pass" || !slices.Equal(args, want) {
			t.Errorf("%q is %s, giving %q, want %q", d, what, args, want)
		}
	}
	// A whole name is that option's, though it starts another's too.
	for d, want := range map[string][]string{
		"--mem=1G": {"--mem=1G"}, "--gres=gpu:1": {"--gres=gpu:1"}, "--gpus=2": {"--gpus=2"}, "--ntasks=2": {"--ntasks=2"},
		"-OC a100": {"--overcommit", "--constraint=a100"}, "-OCa100": {"--overcommit", "--constraint=a100"},
	} {
		if what, args, _ := directiveOf(t, d); what == "pass" || !slices.Equal(args, want) {
			t.Errorf("%q is %s, giving %q, want %q", d, what, args, want)
		}
	}
	for d, want := range map[string][2]string{
		"--me=1":           {"ambiguous", "--me"},
		"--c=1":            {"ambiguous", "--c"},
		"--cluste=x":       {"ambiguous", "--cluste"},
		"--extr=x":         {"ambiguous", "--extr"},
		"--tres-=x":        {"ambiguous", "--tres-"},
		"--nosuch":         {"unknown", "--nosuch"},
		"--share":          {"unknown", "--share"},
		"--=x":             {"unknown", "--"},
		"-X":               {"unknown", "-X"},
		"-Hy":              {"unknown", "-y"},
		"-C":               {"argument", "--constraint"},
		"-OC":              {"argument", "--constraint"},
		"--contiguous=yes": {"argument", "--contiguous"},
		"a100":             {"operand", "a100"},
		"--":               {"end", "--"},
		"--comment=x -- y": {"end", "--"},
		"-":                {"operand", "-"},
		"--comment=a b":    {"operand", "b"},
		"--contiguous x":   {"operand", "x"},
		"-k off":           {"operand", "off"},
		"-C a100 /bin/sh":  {"operand", "/bin/sh"},
		// Each option of several together is held to the rules.
		"-Ov":                 {"output", "--verbose"},
		"-OH":                 {"meridian", "--hold"},
		"--comment=a --qos=b": {"qos", "--qos"},
		"--outp=/tmp/x":       {"meridian", "--output"},
		"--exp=NONE":          {"ambiguous", "--exp"},
		"--export-f=/tmp/env": {"environment", "--export-file"},
		"--over":              {"ambiguous", "--over"},
		"--overs":             {"exclusive", "--oversubscribe"},
		// Values that have sbatch print help, and not submit the job.
		"--gres=help":             {"output", "--gres"},
		"--gres=LIST":             {"output", "--gres"},
		"--gres List":             {"output", "--gres"},
		"--mem-bind=help":         {"output", "--mem-bind"},
		"--mem-bind=verbose,Help": {"output", "--mem-bind"},
		"--hint=help":             {"output", "--hint"},
		"--hint=HELP":             {"output", "--hint"},
	} {
		if what, _, option := directiveOf(t, d); what != "refused:"+want[0] || option != want[1] {
			t.Errorf("%q is %s, naming %q, want refused:%s naming %q", d, what, option, want[0], want[1])
		}
	}
}

// TestDirectiveSettings checks the directives setting: a list of at most
// 64 texts, each at most 1 KiB, of no control character, quote or
// backslash, and not only spaces, each read as sbatch's options, in the
// order given; and a directive it refuses is scheduler_directive_refused,
// of the first.
func TestDirectiveSettings(t *testing.T) {
	t.Parallel()
	s := new(Scheduler)
	got, err := s.Settings("m", jsontext.Value(`{"partition":"debug","directives":["--constraint=a100","--comment=x -k","--mem=64G"]}`))
	if err != nil {
		t.Fatal(err)
	}
	if len(got.Directives) != 3 || got.Directives[0].Text != "--constraint=a100" || !slices.Equal(got.Directives[1].Args, []string{"--comment=x", "--no-kill"}) ||
		!slices.Equal(got.Directives[2].Sets, []string{"memory"}) {
		t.Errorf("the directives are %+v", got.Directives)
	}
	if got, err := s.Settings("m", jsontext.Value(`{"directives":[]}`)); err != nil || len(got.Directives) != 0 {
		t.Errorf("no directives: %+v, %v", got, err)
	}
	many := `"--comment=x"` + strings.Repeat(`,"--comment=x"`, maxDirectives)
	for raw, reason := range map[string]string{
		`"--comment=x"`:          "type",
		`[1]`:                    "type",
		`{"a":"b"}`:              "type",
		`[""]`:                   "value",
		`["   "]`:                "value",
		`["--comment=a\tb"]`:     "value",
		`["--comment=a\nb"]`:     "value",
		`["--comment=\"a b\""]`:  "value",
		`["--comment='a b'"]`:    "value",
		`["--comment=a\\ b"]`:    "value",
		`["--comment=a\u0085b"]`: "value",
		`["--comment=` + strings.Repeat("x", maxDirectiveLen) + `"]`: "value",
		`[` + many + `]`: "value",
	} {
		_, err := s.Settings("m", jsontext.Value(`{"directives":`+raw+`}`))
		got := kindtest.Want(t, err, problems.MemberSettingInvalid)
		if got.Params["key"] != "directives" || got.Params["reason"] != reason {
			t.Errorf("%.60s: params %v, want %s", raw, got.Params, reason)
		}
	}
	// The longest directive, and as many as there may be, pass.
	if _, err := s.Settings("m", jsontext.Value(`{"directives":["--comment=`+strings.Repeat("x", maxDirectiveLen-10)+`"]}`)); err != nil {
		t.Errorf("a directive of %d bytes: %v", maxDirectiveLen, err)
	}
	if _, err := s.Settings("m", jsontext.Value(`{"directives":[`+strings.TrimPrefix(many, `"--comment=x",`)+`]}`)); err != nil {
		t.Errorf("%d directives: %v", maxDirectives, err)
	}
	_, err = s.Settings("m", jsontext.Value(`{"directives":["--comment=x","--output=/tmp/o","--time=5"]}`))
	if got := kindtest.Want(t, err, problems.SchedulerDirectiveRefused); got.Params["directive"] != "--output=/tmp/o" || got.Params["reason"] != "meridian" {
		t.Errorf("the first directive refused: %v", got.Params)
	}
	// Beside cpus-per-task, a directive that sets the CPUs of a task, as
	// any start or short form of its options gives them, is refused; one
	// that sets the job's tasks passes, and so do they all without it.
	for directive, option := range map[string]string{
		"-c 2": "--cpus-per-task", "--cpus-per-t=2": "--cpus-per-task", "-C a100 --cpus-per-gpu=4": "--cpus-per-gpu",
		// sbatch 24.11 won't take a tres-per-task of cpu beside it.
		"--tres-per-task=cpu=4": "--tres-per-task", "--tres-per-task=gres/gpu:1,CPU:2": "--tres-per-task",
	} {
		raw := `{"directives":["--comment=x","` + directive + `"]`
		_, err := s.Settings("m", jsontext.Value(raw+`,"cpus-per-task":2}`))
		if got := kindtest.Want(t, err, problems.SchedulerDirectiveRefused); got.Params["directive"] != directive || got.Params["option"] != option || got.Params["reason"] != "cpus-per-task" {
			t.Errorf("%s beside cpus-per-task: %v", directive, got.Params)
		}
		if _, err := s.Settings("m", jsontext.Value(raw+`}`)); err != nil {
			t.Errorf("%s without cpus-per-task: %v", directive, err)
		}
	}
	if got, err := s.Settings("m", jsontext.Value(`{"directives":["--ntasks=4","--tres-per-task=gres/gpu:1"],"cpus-per-task":2}`)); err != nil || got.CPUsPerTask != 2 {
		t.Errorf("--ntasks beside cpus-per-task: %+v, %v", got, err)
	}
}
