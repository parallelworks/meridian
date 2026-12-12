package slurm

import (
	"encoding/json/jsontext"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/parallelworks/meridian/backend/batch"
	"github.com/parallelworks/meridian/internal/kindtest"
	"github.com/parallelworks/meridian/plan"
	"github.com/parallelworks/meridian/problems"
)

// paramsOf reads params as a run's runs-on: params: are read, numbers
// as int64 and float64.
func paramsOf(t *testing.T, params string) plan.Data {
	t.Helper()
	var d plan.Data
	if err := d.UnmarshalJSON([]byte(params)); err != nil {
		t.Fatal(err)
	}
	return d
}

// envSettings is what a member's settings decode to, with its directives'
// texts in place of the directives, which TestSettingsFromParams checks
// alone.
type envSettings struct {
	batch.Settings
	directives []string
}

// decoded returns what raw, a member's settings, decodes to.
func decoded(t *testing.T, raw jsontext.Value) envSettings {
	t.Helper()
	s, err := new(Scheduler).Settings("env", raw)
	if err != nil {
		t.Fatalf("the settings %s don't decode: %v", raw, err)
	}
	out := envSettings{Settings: *s}
	for _, d := range s.Directives {
		out.directives = append(out.directives, d.Text)
	}
	out.Directives = nil
	return out
}

// TestSettingsFromParams checks the settings of a scheduler environment's
// member, each field of its params, with its default, as a number, text or
// a boolean, as YAML and JSON give them, as they decode through the
// backend's own settings, as groups.yaml's do.
func TestSettingsFromParams(t *testing.T) {
	t.Parallel()
	defaults := envSettings{Partition: "debug", Nodes: 1, Exclusive: true, directives: []string{"--ntasks=1"}}
	with := func(f func(*envSettings)) envSettings {
		s := defaults
		s.directives = slices.Clone(s.directives)
		f(&s)
		return s
	}
	for _, tc := range []struct {
		params string
		want   envSettings
	}{
		{`null`, defaults},
		{`{}`, defaults},
		// Null is a parameter left out, as "" is an account or a QoS.
		{`{"numNodes":null,"ntasks":null,"cpusPerTask":null,"walltime":null,"account":null,"qos":"","exclusive":null,"schedulerDirectives":null}`, defaults},
		{
			`{"numNodes":2,"ntasks":4,"cpusPerTask":8,"walltime":"02:00:00","account":"proj","qos":"high","exclusive":false,` +
				`"schedulerDirectives":"#SBATCH --constraint=ib --mail-type=END\n# a comment\n\n#SBATCH -C a100 # a comment\n#!/bin/bash\n"}`,
			envSettings{
				Partition: "debug", Nodes: 2, CPUsPerTask: 8, WalltimeSeconds: 7200, Account: "proj", QOS: "high",
				directives: []string{"--ntasks=4", "--constraint=ib --mail-type=END", "-C a100"},
			},
		},
		// Numbers and booleans as text, with space around them or not.
		{`{"numNodes":"2","ntasks":" 3 ","cpusPerTask":"4","exclusive":"false"}`, with(func(s *envSettings) {
			s.Nodes, s.CPUsPerTask, s.Exclusive, s.directives = 2, 4, false, []string{"--ntasks=3"}
		})},
		{`{"exclusive":"True"}`, defaults},
		{`{"exclusive":true,"numNodes":1.0}`, defaults},
		// An account that YAML reads as a number.
		{`{"account":1234}`, with(func(s *envSettings) { s.Account = "1234" })},
		// Walltimes as Slurm's --time takes them: a number is minutes.
		{`{"walltime":"90"}`, with(func(s *envSettings) { s.WalltimeSeconds = 5400 })},
		{`{"walltime":90}`, with(func(s *envSettings) { s.WalltimeSeconds = 5400 })},
		{`{"walltime":"90:30"}`, with(func(s *envSettings) { s.WalltimeSeconds = 5430 })},
		{`{"walltime":"0:30"}`, with(func(s *envSettings) { s.WalltimeSeconds = 30 })},
		{`{"walltime":"1:30:00"}`, with(func(s *envSettings) { s.WalltimeSeconds = 5400 })},
		{`{"walltime":" 02:00:00 "}`, with(func(s *envSettings) { s.WalltimeSeconds = 7200 })},
		{`{"walltime":"1-0"}`, with(func(s *envSettings) { s.WalltimeSeconds = 86400 })},
		{`{"walltime":"1-2:30"}`, with(func(s *envSettings) { s.WalltimeSeconds = 95400 })},
		{`{"walltime":"1-2:30:15"}`, with(func(s *envSettings) { s.WalltimeSeconds = 95415 })},
		// As Slurm adds a time's parts, whatever each is.
		{`{"walltime":"0:90:00"}`, with(func(s *envSettings) { s.WalltimeSeconds = 5400 })},
		{`{"walltime":"366-0"}`, with(func(s *envSettings) { s.WalltimeSeconds = maxWalltime })},
		// Directives: lines of spaces and tabs, as sbatch splits them; a
		// line's comment, from a # within an option on; CRLF's lines; the
		// bare #SBATCH, of nothing; a #SBATCH that sbatch doesn't take, in
		// another case, or after # and a space, a comment, as is one
		// after spaces (TestLiveScriptDirectives).
		{"{\"schedulerDirectives\":\"  \\t\\n#SBATCH\\t-C  a100\\t--comment=a#b -k\\r\\n#SBATCH\\n#sbatch --output=/x\\n# SBATCH --output=/x\\n  # --output=/x\\n#SBATCH--mail-type=END\\n\"}", with(func(s *envSettings) {
			s.directives = append(s.directives, "-C a100 --comment=a", "--mail-type=END")
		})},
		// The setting of a task's CPUs passes beside a directive that sets
		// the CPUs of a task where it isn't set.
		{`{"schedulerDirectives":"#SBATCH -c 2"}`, with(func(s *envSettings) { s.directives = append(s.directives, "-c 2") })},
	} {
		raw, err := SettingsFromParams("env", "debug", paramsOf(t, tc.params))
		if err != nil {
			t.Errorf("%s: %v", tc.params, err)
			continue
		}
		if got := decoded(t, raw); !reflect.DeepEqual(got, tc.want) {
			t.Errorf("%s:\n got %+v\nwant %+v", tc.params, got, tc.want)
		}
	}
	// The settings are groups.yaml's keys, in their order.
	raw, err := SettingsFromParams("env", "gpu", paramsOf(t, `{"numNodes":2,"ntasks":4,"cpusPerTask":8,"walltime":"02:00:00","account":"proj","qos":"high","exclusive":false,"schedulerDirectives":"#SBATCH -C a100"}`))
	want := `{"account":"proj","cpus-per-task":8,"directives":["--ntasks=4","-C a100"],"exclusive":false,"nodes":2,"partition":"gpu","qos":"high","walltime":7200}`
	if err != nil || string(raw) != want {
		t.Errorf("the settings are %s, %v, want %s", raw, err, want)
	}
	// The partition is the cluster's default where the environment names
	// none; a Go map's params, as a platform gives them, are read alike.
	raw, err = SettingsFromParams("env", "", plan.DataOf(map[string]any{"numNodes": 3, "ntasks": int64(3), "walltime": "10"}))
	if got := decoded(t, raw); err != nil || got.Partition != "" || got.Nodes != 3 || got.WalltimeSeconds != 600 || !slices.Equal(got.directives, []string{"--ntasks=3"}) {
		t.Errorf("a Go map's params: %+v, %v", got, err)
	}
	// The directives' order is the member's: ntasks's, then the
	// environment's, as sbatch reads them.
	raw, err = SettingsFromParams("env", "debug", paramsOf(t, `{"schedulerDirectives":"#SBATCH --mem=1G\n#SBATCH --gres=gpu:1"}`))
	if got := decoded(t, raw); err != nil || !slices.Equal(got.directives, []string{"--ntasks=1", "--mem=1G", "--gres=gpu:1"}) {
		t.Errorf("the directives are %v, %v", got.directives, err)
	}
}

// TestSettingsFromParamsRefuses checks what SettingsFromParams refuses: a
// key it doesn't take, a value of another type, or one it can't use, of
// the first such key, as they sort, named as params names it; and a
// directive the backend refuses, as groups.yaml's.
func TestSettingsFromParamsRefuses(t *testing.T) {
	t.Parallel()
	lines := func(n int, line string) string { return strings.Repeat(line+`\n`, n) }
	for params, want := range map[string][2]string{
		`[]`:                                        {"params", "type"},
		`"x"`:                                       {"params", "type"},
		`{"partition":"gpu"}`:                       {"partition", "unknown"},
		`{"gpus":1}`:                                {"gpus", "unknown"},
		`{"zzz":1,"aaa":1}`:                         {"aaa", "unknown"},
		`{"NumNodes":2}`:                            {"NumNodes", "unknown"},
		`{"numNodes":0}`:                            {"numNodes", "value"},
		`{"numNodes":-1}`:                           {"numNodes", "value"},
		`{"numNodes":1.5}`:                          {"numNodes", "value"},
		`{"numNodes":"1.5"}`:                        {"numNodes", "value"},
		`{"numNodes":"two"}`:                        {"numNodes", "value"},
		`{"numNodes":""}`:                           {"numNodes", "value"},
		`{"numNodes":1e12}`:                         {"numNodes", "value"},
		`{"numNodes":true}`:                         {"numNodes", "type"},
		`{"numNodes":[2]}`:                          {"numNodes", "type"},
		`{"ntasks":0}`:                              {"ntasks", "value"},
		`{"ntasks":{}}`:                             {"ntasks", "type"},
		`{"cpusPerTask":"0"}`:                       {"cpusPerTask", "value"},
		`{"cpusPerTask":false}`:                     {"cpusPerTask", "type"},
		`{"walltime":""}`:                           {"walltime", "value"},
		`{"walltime":"INFINITE"}`:                   {"walltime", "value"},
		`{"walltime":"UNLIMITED"}`:                  {"walltime", "value"},
		`{"walltime":"-1"}`:                         {"walltime", "value"},
		`{"walltime":-1}`:                           {"walltime", "value"},
		`{"walltime":"0"}`:                          {"walltime", "value"},
		`{"walltime":"0:00:00"}`:                    {"walltime", "value"},
		`{"walltime":"1h"}`:                         {"walltime", "value"},
		`{"walltime":"1.5"}`:                        {"walltime", "value"},
		`{"walltime":1.5}`:                          {"walltime", "value"},
		`{"walltime":"1:2:3:4"}`:                    {"walltime", "value"},
		`{"walltime":"1-"}`:                         {"walltime", "value"},
		`{"walltime":"1-2:3:4:5"}`:                  {"walltime", "value"},
		`{"walltime":"1:-2"}`:                       {"walltime", "value"},
		`{"walltime":"366-0:00:01"}`:                {"walltime", "value"},
		`{"walltime":"99999999999"}`:                {"walltime", "value"},
		`{"walltime":true}`:                         {"walltime", "type"},
		`{"account":"a,b"}`:                         {"account", "value"},
		`{"account":"a:b"}`:                         {"account", "value"},
		`{"account":1.5}`:                           {"account", "value"},
		`{"qos":["high"]}`:                          {"qos", "type"},
		`{"qos":true}`:                              {"qos", "type"},
		`{"exclusive":"yes"}`:                       {"exclusive", "value"},
		`{"exclusive":1}`:                           {"exclusive", "type"},
		`{"schedulerDirectives":1}`:                 {"schedulerDirectives", "type"},
		`{"schedulerDirectives":[]}`:                {"schedulerDirectives", "type"},
		`{"schedulerDirectives":"--constraint=ib"}`: {"schedulerDirectives", "value"},
		`{"schedulerDirectives":"#SBATCH -C ib\nhostname"}`: {"schedulerDirectives", "value"},
		// sbatch reads no #SBATCH after spaces, which the platform's script
		// may leave out.
		`{"schedulerDirectives":"#SBATCH -C ib\n  #SBATCH -k"}`:                                    {"schedulerDirectives", "value"},
		`{"schedulerDirectives":"#SBATCH --comment=\"a b\""}`:                                      {"schedulerDirectives", "value"},
		`{"schedulerDirectives":"#SBATCH --comment='a b'"}`:                                        {"schedulerDirectives", "value"},
		`{"schedulerDirectives":"#SBATCH --comment=a\\\\#b"}`:                                      {"schedulerDirectives", "value"},
		`{"schedulerDirectives":"#SBATCH --comment=a\u0085b"}`:                                     {"schedulerDirectives", "value"},
		`{"schedulerDirectives":"#SBATCH --comment=` + strings.Repeat("x", maxDirectiveLen) + `"}`: {"schedulerDirectives", "value"},
		// More than 4096 bytes, though each line is a comment.
		`{"schedulerDirectives":"` + lines(maxSchedulerDirectives/8+1, "# 45678") + `"}`: {"schedulerDirectives", "value"},
		// More directives than a member gives, with ntasks's.
		`{"schedulerDirectives":"` + lines(maxDirectives, "#SBATCH -k") + `"}`: {"schedulerDirectives", "value"},
		`{"partition":"x","schedulerDirectives":"--x"}`:                        {"partition", "unknown"},
	} {
		_, err := SettingsFromParams("env", "debug", paramsOf(t, params))
		got := kindtest.Want(t, err, problems.MemberSettingInvalid)
		if got.Params["key"] != want[0] || got.Params["reason"] != want[1] || got.Params["member"] != "env" {
			t.Errorf("%.80s: params %v, want %v", params, got.Params, want)
		}
	}
	// The longest schedulerDirectives, and as many directives as a member
	// gives, pass.
	for _, params := range []string{
		`{"schedulerDirectives":"` + lines(maxSchedulerDirectives/8, "# 45678") + `"}`,
		`{"schedulerDirectives":"` + lines(maxDirectives-1, "#SBATCH -k") + `"}`,
	} {
		if _, err := SettingsFromParams("env", "debug", paramsOf(t, params)); err != nil {
			t.Errorf("%.80s: %v", params, err)
		}
	}
	_, err := SettingsFromParams("env", "a,b", plan.Data{})
	if got := kindtest.Want(t, err, problems.MemberSettingInvalid); got.Params["key"] != "partition" || got.Params["reason"] != "value" {
		t.Errorf("a partition that is no name: %v", got.Params)
	}
	// A directive the backend refuses, as groups.yaml's, makes the
	// environment one that can't be used; and so does one that sets what
	// a parameter sets: the job's tasks, and the CPUs of a task beside
	// cpusPerTask.
	for params, want := range map[string][3]string{
		`{"schedulerDirectives":"#SBATCH -C ib\n#SBATCH --output=/tmp/x"}`:      {"--output=/tmp/x", "--output", "meridian"},
		`{"schedulerDirectives":"#SBATCH --time=5"}`:                            {"--time=5", "--time", "meridian"},
		`{"schedulerDirectives":"#SBATCH -p gpu"}`:                              {"-p gpu", "--partition", "partition"},
		`{"schedulerDirectives":"#SBATCH -N 2"}`:                                {"-N 2", "--nodes", "nodes"},
		`{"schedulerDirectives":"#SBATCH --exclusive"}`:                         {"--exclusive", "--exclusive", "exclusive"},
		`{"schedulerDirectives":"#SBATCH -C ib extra"}`:                         {"-C ib extra", "extra", "operand"},
		`{"schedulerDirectives":"#SBATCH --ntasks=4"}`:                          {"--ntasks=4", "--ntasks", "meridian"},
		`{"schedulerDirectives":"#SBATCH -Cib -n2"}`:                            {"-Cib -n2", "--ntasks", "meridian"},
		`{"cpusPerTask":2,"schedulerDirectives":"#SBATCH -c 4"}`:                {"-c 4", "--cpus-per-task", "cpus-per-task"},
		`{"cpusPerTask":2,"schedulerDirectives":"#SBATCH --cpus-per-gpu=4"}`:    {"--cpus-per-gpu=4", "--cpus-per-gpu", "cpus-per-task"},
		`{"cpusPerTask":"2","schedulerDirectives":"#SBATCH --cpus-per-t=4 -k"}`: {"--cpus-per-t=4 -k", "--cpus-per-task", "cpus-per-task"},
	} {
		_, err := SettingsFromParams("env", "debug", paramsOf(t, params))
		got := kindtest.Want(t, err, problems.SchedulerDirectiveRefused)
		if got.Params["directive"] != want[0] || got.Params["option"] != want[1] || got.Params["reason"] != want[2] || got.Params["member"] != "env" {
			t.Errorf("%s: params %v, want %v", params, got.Params, want)
		}
	}
}
