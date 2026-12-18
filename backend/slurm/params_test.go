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
	// The tasks of a node, which TestTasksPerNode checks.
	out.TasksPerNode = 0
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
		// Booleans as format 1 reads them (plan.ParseBool): a number, true
		// unless 0, and what strconv.ParseBool reads.
		{`{"exclusive":0}`, with(func(s *envSettings) { s.Exclusive = false })},
		{`{"exclusive":1}`, defaults},
		{`{"exclusive":"F"}`, with(func(s *envSettings) { s.Exclusive = false })},
		{`{"exclusive":"1"}`, defaults},
		// A count as text reads as the number it writes: 2.0 as 2.
		{`{"numNodes":"2.0","ntasks":" 3.0 "}`, with(func(s *envSettings) { s.Nodes, s.directives = 2, []string{"--ntasks=3"} })},
		// A blank cpusPerTask is left out, as an account is.
		{`{"cpusPerTask":""}`, defaults},
		{`{"cpusPerTask":"  ","account":""}`, defaults},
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
		// line's comment, from a # within an option on; CRLF's lines,
		// deliberately, though sbatch refuses a script of them, as a
		// platform's form gives text so, and its script writes it anew; the
		// bare #SBATCH, of nothing; a #SBATCH that sbatch doesn't take, in
		// another case, or after # and a space, a comment, as is one
		// after spaces (TestLiveScriptDirectives).
		{"{\"schedulerDirectives\":\"  \\t\\n#SBATCH\\t-C  a100\\t--comment=a#b -k\\r\\n#SBATCH\\n#sbatch --output=/x\\n# SBATCH --output=/x\\n  # --output=/x\\n#SBATCH--mail-type=END\\n\"}", with(func(s *envSettings) {
			s.directives = append(s.directives, "-C a100 --comment=a", "--mail-type=END")
		})},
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
		`[]`:                         {"params", "type"},
		`"x"`:                        {"params", "type"},
		`{"partition":"gpu"}`:        {"partition", "unknown"},
		`{"gpus":1}`:                 {"gpus", "unknown"},
		`{"zzz":1,"aaa":1}`:          {"aaa", "unknown"},
		`{"NumNodes":2}`:             {"NumNodes", "unknown"},
		`{"numNodes":0}`:             {"numNodes", "value"},
		`{"numNodes":-1}`:            {"numNodes", "value"},
		`{"numNodes":1.5}`:           {"numNodes", "value"},
		`{"numNodes":"1.5"}`:         {"numNodes", "value"},
		`{"numNodes":"two"}`:         {"numNodes", "value"},
		`{"numNodes":""}`:            {"numNodes", "value"},
		`{"numNodes":1e12}`:          {"numNodes", "value"},
		`{"numNodes":true}`:          {"numNodes", "type"},
		`{"numNodes":[2]}`:           {"numNodes", "type"},
		`{"ntasks":0}`:               {"ntasks", "value"},
		`{"ntasks":{}}`:              {"ntasks", "type"},
		`{"cpusPerTask":"0"}`:        {"cpusPerTask", "value"},
		`{"cpusPerTask":false}`:      {"cpusPerTask", "type"},
		`{"walltime":""}`:            {"walltime", "value"},
		`{"walltime":"INFINITE"}`:    {"walltime", "value"},
		`{"walltime":"UNLIMITED"}`:   {"walltime", "value"},
		`{"walltime":"-1"}`:          {"walltime", "value"},
		`{"walltime":-1}`:            {"walltime", "value"},
		`{"walltime":"0"}`:           {"walltime", "value"},
		`{"walltime":"0:00:00"}`:     {"walltime", "value"},
		`{"walltime":"1h"}`:          {"walltime", "value"},
		`{"walltime":"1.5"}`:         {"walltime", "value"},
		`{"walltime":1.5}`:           {"walltime", "value"},
		`{"walltime":"1:2:3:4"}`:     {"walltime", "value"},
		`{"walltime":"1-"}`:          {"walltime", "value"},
		`{"walltime":"1-2:3:4:5"}`:   {"walltime", "value"},
		`{"walltime":"1:-2"}`:        {"walltime", "value"},
		`{"walltime":"366-0:00:01"}`: {"walltime", "value"},
		`{"walltime":"99999999999"}`: {"walltime", "value"},
		`{"walltime":true}`:          {"walltime", "type"},
		`{"account":"a,b"}`:          {"account", "value"},
		`{"account":"a:b"}`:          {"account", "value"},
		`{"account":1.5}`:            {"account", "value"},
		`{"qos":["high"]}`:           {"qos", "type"},
		`{"qos":true}`:               {"qos", "type"},
		`{"exclusive":"yes"}`:        {"exclusive", "value"},
		`{"exclusive":[true]}`:       {"exclusive", "type"},
		// Blank, or what strconv.ParseBool doesn't read, as format 1 reads
		// a boolean elsewhere.
		`{"exclusive":""}`:      {"exclusive", "value"},
		`{"exclusive":" true"}`: {"exclusive", "value"},
		// Blank counts and times are refused; a blank cpusPerTask is left
		// out, as an account is.
		`{"ntasks":""}`:              {"ntasks", "value"},
		`{"ntasks":"  "}`:            {"ntasks", "value"},
		`{"numNodes":"2.5"}`:         {"numNodes", "value"},
		`{"numNodes":"1e1"}`:         {"numNodes", "value"},
		`{"numNodes":"0x2"}`:         {"numNodes", "value"},
		`{"schedulerDirectives":1}`:  {"schedulerDirectives", "type"},
		`{"schedulerDirectives":[]}`: {"schedulerDirectives", "type"},
		// sbatch reads no #SBATCH after spaces, which the platform's script
		// may leave out.
		// More than 4096 bytes, though each line is a comment.
		`{"schedulerDirectives":"` + lines(maxSchedulerDirectives/8+1, "# 45678") + `"}`: {"schedulerDirectives", "long"},
		// More directives than a member gives, with ntasks's.
		`{"schedulerDirectives":"` + lines(maxDirectives, "#SBATCH -k") + `"}`: {"schedulerDirectives", "many"},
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
	// environment one that can't be used, of the line as it is written, a
	// folded option before it or not; so does one that gives a setting a
	// value it can't hold (value), and --oversubscribe, which sbatch won't
	// take beside --exclusive; and so does --cpus-per-gpu beside the CPUs
	// of a task, of the parameter or of a directive.
	for params, want := range map[string][3]string{
		`{"schedulerDirectives":"#SBATCH -C ib\n#SBATCH --output=/tmp/x"}`: {"--output=/tmp/x", "--output", "meridian"},
		// #SLURM's lines are sbatch's directives, as #SBATCH's are.
		`{"schedulerDirectives":"#SLURM --output=/tmp/x"}`: {"--output=/tmp/x", "--output", "meridian"},
		// A line a member's directive can't carry, named as it is written,
		// for what is wrong with it: a line that is no comment, which the
		// platform's script would run; a #SBATCH or #SLURM after
		// whitespace, which sbatch reads as a comment; an argument with a
		// space, or a quote or a backslash, as sbatch reads its quotes and
		// escapes; a control character; a line longer than a directive; a
		// quote that isn't ended, or an argument that starts with :, which
		// sbatch refuses; and hetjob or packjob, which start another
		// component of a heterogeneous job.
		`{"schedulerDirectives":"--constraint=ib"}`:              {"--constraint=ib", "--constraint=ib", "command"},
		`{"schedulerDirectives":"#SBATCH -C ib\nhostname -f"}`:   {"hostname -f", "hostname", "command"},
		`{"schedulerDirectives":"#SBATCH -C ib\n  #SBATCH -k"}`:  {"#SBATCH -k", "#SBATCH", "indented"},
		`{"schedulerDirectives":"\t#SLURM -k"}`:                  {"#SLURM -k", "#SLURM", "indented"},
		`{"schedulerDirectives":"#SBATCH --comment=\"a b\" -k"}`: {`--comment="a b" -k`, "--comment=a b", "space"},
		`{"schedulerDirectives":"#SBATCH --comment='a#b c'"}`:    {`--comment='a#b c'`, "--comment=a#b c", "space"},
		`{"schedulerDirectives":"#SBATCH --comment=a\\ b"}`:      {`--comment=a\ b`, "--comment=a b", "space"},
		`{"schedulerDirectives":"#SBATCH --comment=a\\\"b"}`:     {`--comment=a\"b`, `--comment=a"b`, "quote"},
		`{"schedulerDirectives":"#SBATCH --comment=\"a'b\""}`:    {`--comment="a'b"`, `--comment=a'b`, "quote"},
		`{"schedulerDirectives":"#SBATCH --comment=a\\\\b"}`:     {`--comment=a\\b`, `--comment=a\b`, "quote"},
		`{"schedulerDirectives":"#SBATCH --comment=a\u0085b"}`:   {"--comment=a\u0085b", "#SBATCH", "control"},
		`{"schedulerDirectives":"#SLURM --comment=a\u0007b"}`:    {"--comment=a\u0007b", "#SLURM", "control"},
		`{"schedulerDirectives":"#SBATCH --comment=\"x"}`:        {`--comment="x`, `"`, "syntax"},
		// Named as written, quotes and all, whatever refuses it: getopt_long,
		// or a folded setting.
		`{"schedulerDirectives":"#SBATCH -C \"ib\" extra"}`:                    {`-C "ib" extra`, "extra", "operand"},
		`{"schedulerDirectives":"#SBATCH -N '2-4'"}`:                           {`-N '2-4'`, "--nodes", "value"},
		`{"schedulerDirectives":"#SBATCH -C :x"}`:                              {"-C :x", ":", "syntax"},
		`{"schedulerDirectives":"#SBATCH -N 1\n#SBATCH hetjob\n#SBATCH -N 2"}`: {"hetjob", "hetjob", "hetjob"},
		`{"schedulerDirectives":"#SBATCH -C ib PackJob"}`:                      {"-C ib PackJob", "PackJob", "hetjob"},
		// #PBS and #BSUB lines, which sbatch reads as its own options, the
		// first of them, after every line is read; after whitespace,
		// which sbatch reads as a comment, and the platform's script may
		// give without it, indented.
		`{"schedulerDirectives":"#PBS -q other"}`:                                                  {"#PBS -q other", "#PBS", "pbs"},
		`{"schedulerDirectives":"#SBATCH -C ib\n#BSUB -W 60\n#PBS -l walltime=4:00:00"}`:           {"#BSUB -W 60", "#BSUB", "pbs"},
		`{"schedulerDirectives":"#PBSfoo"}`:                                                        {"#PBSfoo", "#PBS", "pbs"},
		`{"schedulerDirectives":"#SBATCH -k\n  #PBS -q other"}`:                                    {"#PBS -q other", "#PBS", "indented"},
		`{"schedulerDirectives":"#SBATCH --comment=` + strings.Repeat("x", maxDirectiveLen) + `"}`: {"--comment=" + strings.Repeat("x", maxDirectiveLen), "#SBATCH", "long"},
		// A line whose options left, in their long forms, are longer than
		// a directive may be, though the line isn't.
		`{"schedulerDirectives":"#SLURM -N 2` + strings.Repeat(" -k", 150) + `"}`: {"-N 2" + strings.Repeat(" -k", 150), "#SLURM", "long"},
		`{"schedulerDirectives":"#SBATCH -N 2 --output=/tmp/x"}`:                  {"-N 2 --output=/tmp/x", "--output", "meridian"},
		`{"schedulerDirectives":"#SBATCH --chdir=/tmp"}`:                          {"--chdir=/tmp", "--chdir", "meridian"},
		`{"schedulerDirectives":"#SBATCH -J x"}`:                                  {"-J x", "--job-name", "meridian"},
		`{"schedulerDirectives":"#SBATCH -a 1-2"}`:                                {"-a 1-2", "--array", "meridian"},
		`{"schedulerDirectives":"#SBATCH --dependency=afterok:1"}`:                {"--dependency=afterok:1", "--dependency", "meridian"},
		`{"schedulerDirectives":"#SBATCH --export=NONE"}`:                         {"--export=NONE", "--export", "environment"},
		`{"schedulerDirectives":"#SBATCH --wrap=x"}`:                              {"--wrap=x", "--wrap", "meridian"},
		`{"schedulerDirectives":"#SBATCH -H"}`:                                    {"-H", "--hold", "meridian"},
		`{"schedulerDirectives":"#SBATCH --time-min=5"}`:                          {"--time-min=5", "--time-min", "meridian"},
		`{"schedulerDirectives":"#SBATCH --core-spec=1"}`:                         {"--core-spec=1", "--core-spec", "exclusive"},
		`{"schedulerDirectives":"#SBATCH --thread-spec=1"}`:                       {"--thread-spec=1", "--thread-spec", "exclusive"},
		// --oversubscribe beside an --exclusive, which sbatch refuses in
		// either order: the parameter's, which the platform's script gives,
		// and a directive's, before it or after it, of any value.
		`{"schedulerDirectives":"#SBATCH -s"}`:                                                      {"-s", "--oversubscribe", "oversubscribe"},
		`{"exclusive":"true","schedulerDirectives":"#SBATCH -C ib --overs"}`:                        {"-C ib --overs", "--oversubscribe", "oversubscribe"},
		`{"exclusive":false,"schedulerDirectives":"#SBATCH -s\n#SBATCH --exclusive"}`:               {"-s", "--oversubscribe", "oversubscribe"},
		`{"exclusive":false,"schedulerDirectives":"#SBATCH --exclusive\n#SBATCH -s"}`:               {"-s", "--oversubscribe", "oversubscribe"},
		`{"exclusive":false,"schedulerDirectives":"#SBATCH --exclusive=oversubscribe\n#SBATCH -s"}`: {"-s", "--oversubscribe", "oversubscribe"},
		`{"schedulerDirectives":"#SBATCH -C ib extra"}`:                                             {"-C ib extra", "extra", "operand"},
		// sbatch refuses it too, as either of --time and --time-min.
		`{"schedulerDirectives":"#SBATCH --tim=7"}`: {"--tim=7", "--tim", "ambiguous"},
		// Values a setting can't hold.
		// Counts sbatch refuses, as parse_int reads --ntasks and
		// --cpus-per-task, and str_to_nodes --nodes: nothing after the
		// digits, but --nodes's k or m; never 0, or INT_MAX or more.
		`{"schedulerDirectives":"#SBATCH -N 2.0"}`:     {"-N 2.0", "--nodes", "value"},
		`{"schedulerDirectives":"#SBATCH --nodes=2."}`: {"--nodes=2.", "--nodes", "value"},
		`{"schedulerDirectives":"#SBATCH -N 2x"}`:      {"-N 2x", "--nodes", "value"},
		`{"schedulerDirectives":"#SBATCH -N 3000m"}`:   {"-N 3000m", "--nodes", "value"},
		// 2^54+1 thousand, which a multiplication of int64s would wrap to 1024.
		`{"schedulerDirectives":"#SBATCH -N 18014398509481985k"}`: {"-N 18014398509481985k", "--nodes", "value"},
		`{"schedulerDirectives":"#SBATCH -n 2.0"}`:                {"-n 2.0", "--ntasks", "value"},
		`{"schedulerDirectives":"#SBATCH -n 2k"}`:                 {"-n 2k", "--ntasks", "value"},
		`{"schedulerDirectives":"#SBATCH -n 2147483647"}`:         {"-n 2147483647", "--ntasks", "value"},
		`{"schedulerDirectives":"#SBATCH -c 2.0"}`:                {"-c 2.0", "--cpus-per-task", "value"},
		`{"schedulerDirectives":"#SBATCH --cpus-per-task=0x2"}`:   {"--cpus-per-task=0x2", "--cpus-per-task", "value"},
		`{"schedulerDirectives":"#SBATCH -N 2-4"}`:                {"-N 2-4", "--nodes", "value"},
		`{"schedulerDirectives":"#SBATCH --nodes=0"}`:             {"--nodes=0", "--nodes", "value"},
		`{"schedulerDirectives":"#SBATCH -n 0"}`:                  {"-n 0", "--ntasks", "value"},
		`{"schedulerDirectives":"#SBATCH --cpus-per-task=x"}`:     {"--cpus-per-task=x", "--cpus-per-task", "value"},
		`{"schedulerDirectives":"#SBATCH -t UNLIMITED"}`:          {"-t UNLIMITED", "--time", "value"},
		`{"schedulerDirectives":"#SBATCH -t 0"}`:                  {"-t 0", "--time", "value"},
		`{"schedulerDirectives":"#SBATCH -t 1h"}`:                 {"-t 1h", "--time", "value"},
		`{"schedulerDirectives":"#SBATCH -A a,b"}`:                {"-A a,b", "--account", "value"},
		`{"schedulerDirectives":"#SBATCH --qos="}`:                {"--qos=", "--qos", "value"},
		`{"schedulerDirectives":"#SBATCH -p gpu,cpu"}`:            {"-p gpu,cpu", "--partition", "value"},
		`{"schedulerDirectives":"#SBATCH --reservation=r:1"}`:     {"--reservation=r:1", "--reservation", "value"},
		`{"schedulerDirectives":"#SBATCH --exclusive=user"}`:      {"--exclusive=user", "--exclusive", "value"},
		`{"schedulerDirectives":"#SBATCH --exclusive=mcs"}`:       {"--exclusive=mcs", "--exclusive", "value"},
		// The CPUs of a task, of the parameter or of a directive, refuse
		// --cpus-per-gpu beside them, as groups.yaml's cpus-per-task does.
		`{"cpusPerTask":2,"schedulerDirectives":"#SBATCH --cpus-per-gpu=4"}`: {"--cpus-per-gpu=4", "--cpus-per-gpu", "cpus-per-task"},
		`{"schedulerDirectives":"#SBATCH -c 2 --cpus-per-gpu=4"}`:            {"--cpus-per-gpu=4", "--cpus-per-gpu", "cpus-per-task"},
		`{"schedulerDirectives":"#SBATCH --cpus-per-gpu=4\n#SBATCH -c2"}`:    {"--cpus-per-gpu=4", "--cpus-per-gpu", "cpus-per-task"},
	} {
		_, err := SettingsFromParams("env", "debug", paramsOf(t, params))
		got := kindtest.Want(t, err, problems.SchedulerDirectiveRefused)
		if got.Params["directive"] != batch.Said(want[0]) || got.Params["option"] != batch.Said(want[1]) || got.Params["reason"] != want[2] || got.Params["member"] != "env" {
			t.Errorf("%s: params %v, want %v", params, got.Params, want)
		}
	}
}

// TestSettingsFromParamsFolds checks that an environment's directives win
// over its parameters, and over its partition, as the platform's script
// gives them after the options of its parameters: each option a parameter
// or a setting owns, in its long form, its short form, a start of its
// name, and its value after = or as the next argument, sets that setting,
// or the tasks' directive, in their place, the last of several winning;
// what else a line gives stays a directive, in its long form where some
// of the line was taken, and a line all of whose options were taken is
// none.
func TestSettingsFromParamsFolds(t *testing.T) {
	t.Parallel()
	defaults := envSettings{Partition: "debug", Nodes: 1, Exclusive: true, directives: []string{"--ntasks=1"}}
	with := func(f func(*envSettings)) envSettings {
		s := defaults
		s.directives = slices.Clone(s.directives)
		f(&s)
		return s
	}
	ntasks := func(n string) envSettings {
		return with(func(s *envSettings) { s.directives = []string{"--ntasks=" + n} })
	}
	cpus := func(n int) envSettings { return with(func(s *envSettings) { s.CPUsPerTask = n }) }
	walltime := func(n int64) envSettings { return with(func(s *envSettings) { s.WalltimeSeconds = n }) }
	nodes := func(n int) envSettings { return with(func(s *envSettings) { s.Nodes = n }) }
	for params, want := range map[string]envSettings{
		// ntasks: one directive, the environment's, in the parameter's place.
		`{"schedulerDirectives":"#SBATCH --ntasks=4"}`:               ntasks("4"),
		`{"schedulerDirectives":"#SBATCH --ntasks 4"}`:               ntasks("4"),
		`{"schedulerDirectives":"#SBATCH -n 3"}`:                     ntasks("3"),
		`{"schedulerDirectives":"#SBATCH -n3"}`:                      ntasks("3"),
		`{"ntasks":8,"schedulerDirectives":"#SBATCH -n 2"}`:          ntasks("2"),
		`{"schedulerDirectives":"#SBATCH -n 2\n#SBATCH --ntasks=5"}`: ntasks("5"),
		// cpus-per-task.
		`{"schedulerDirectives":"#SBATCH --cpus-per-task=4"}`:    cpus(4),
		`{"schedulerDirectives":"#SBATCH --cpus-per-t 4"}`:       cpus(4),
		`{"schedulerDirectives":"#SBATCH -c4"}`:                  cpus(4),
		`{"cpusPerTask":8,"schedulerDirectives":"#SBATCH -c 2"}`: cpus(2),
		`{"schedulerDirectives":"#SBATCH -c 1\n#SBATCH -c 2"}`:   cpus(2),
		// walltime, of Slurm's --time forms: a number is minutes.
		`{"schedulerDirectives":"#SBATCH --time=90"}`:                        walltime(5400),
		`{"schedulerDirectives":"#SBATCH --time 1:30:00"}`:                   walltime(5400),
		`{"schedulerDirectives":"#SBATCH -t 1-0"}`:                           walltime(86400),
		`{"schedulerDirectives":"#SBATCH -t7"}`:                              walltime(420),
		`{"walltime":"00:30:00","schedulerDirectives":"#SBATCH -t 1:00:00"}`: walltime(3600),
		`{"schedulerDirectives":"#SBATCH -t 10 -t 20"}`:                      walltime(1200),
		// nodes.
		`{"schedulerDirectives":"#SBATCH --nodes=3"}`:          nodes(3),
		`{"schedulerDirectives":"#SBATCH --nodes 3"}`:          nodes(3),
		`{"schedulerDirectives":"#SBATCH -N2"}`:                nodes(2),
		`{"numNodes":4,"schedulerDirectives":"#SBATCH -N 2"}`:  nodes(2),
		`{"schedulerDirectives":"#SBATCH -N 2\n#SBATCH -N 3"}`: nodes(3),
		// Counts as sbatch reads them: a + and leading zeros, and
		// --nodes's k, of 1024, or m, of 1048576.
		`{"schedulerDirectives":"#SBATCH -N +2"}`: nodes(2),
		`{"schedulerDirectives":"#SBATCH -N 02"}`: nodes(2),
		`{"schedulerDirectives":"#SBATCH -N 2k"}`: nodes(2048),
		`{"schedulerDirectives":"#SBATCH -N 1M"}`: nodes(1 << 20),
		`{"schedulerDirectives":"#SBATCH -n +3"}`: ntasks("3"),
		`{"schedulerDirectives":"#SBATCH -c 04"}`: cpus(4),
		// account, qos, reservation and partition, the environment's
		// partition among them.
		`{"schedulerDirectives":"#SBATCH -A proj"}`:                   with(func(s *envSettings) { s.Account = "proj" }),
		`{"account":"x","schedulerDirectives":"#SBATCH --accou=y"}`:   with(func(s *envSettings) { s.Account = "y" }),
		`{"schedulerDirectives":"#SBATCH -A a\n#SBATCH --account b"}`: with(func(s *envSettings) { s.Account = "b" }),
		`{"qos":"low","schedulerDirectives":"#SBATCH -q high"}`:       with(func(s *envSettings) { s.QOS = "high" }),
		`{"schedulerDirectives":"#SBATCH --qo=high"}`:                 with(func(s *envSettings) { s.QOS = "high" }),
		`{"schedulerDirectives":"#SBATCH --reserv=r1"}`:               with(func(s *envSettings) { s.Reservation = "r1" }),
		`{"schedulerDirectives":"#SBATCH -p gpu"}`:                    with(func(s *envSettings) { s.Partition = "gpu" }),
		`{"schedulerDirectives":"#SBATCH --parti=gpu"}`:               with(func(s *envSettings) { s.Partition = "gpu" }),
		// exclusive, of no value or of exclusive, in any case.
		`{"exclusive":false,"schedulerDirectives":"#SBATCH --exclusive"}`:           defaults,
		`{"exclusive":false,"schedulerDirectives":"#SBATCH --exclusi"}`:             defaults,
		`{"exclusive":false,"schedulerDirectives":"#SBATCH --exclusive=EXCLUSIVE"}`: defaults,
		// oversubscribe, of --oversubscribe where no --exclusive is given,
		// the parameter's among them, and of --exclusive=oversubscribe, the
		// last --exclusive winning.
		`{"exclusive":false,"schedulerDirectives":"#SBATCH -s"}`: with(func(s *envSettings) { s.Exclusive, s.Oversubscribe = false, true }),
		`{"exclusive":"false","schedulerDirectives":"#SBATCH --overs -C ib\n#SBATCH -s"}`: with(func(s *envSettings) {
			s.Exclusive, s.Oversubscribe, s.directives = false, true, append(s.directives, "--constraint=ib")
		}),
		`{"schedulerDirectives":"#SBATCH --exclusive=oversubscribe"}`:                                        with(func(s *envSettings) { s.Exclusive, s.Oversubscribe = false, true }),
		`{"exclusive":false,"schedulerDirectives":"#SBATCH --exclusive=Oversubscribe"}`:                      with(func(s *envSettings) { s.Exclusive, s.Oversubscribe = false, true }),
		`{"exclusive":false,"schedulerDirectives":"#SBATCH --exclusive=oversubscribe\n#SBATCH --exclusive"}`: defaults,
		// #PBS and #BSUB lines are comments where --ignore-pbs is given on
		// any line, before or after them, as sbatch then doesn't read them;
		// and so are # PBS and #pbs, which sbatch doesn't read either.
		`{"schedulerDirectives":"#PBS -q other\n#SBATCH --ignore-pbs"}`:       with(func(s *envSettings) { s.directives = append(s.directives, "--ignore-pbs") }),
		`{"schedulerDirectives":"#SBATCH --ignore\n  #BSUB -q other"}`:        with(func(s *envSettings) { s.directives = append(s.directives, "--ignore") }),
		`{"schedulerDirectives":"# PBS -q other\n#pbs -q other\n#bsub -q x"}`: defaults,
		// #SLURM's lines are directives, as #SBATCH's; quotes and escapes
		// are read as sbatch reads them, where what they give holds no
		// whitespace, a # in quotes or after a backslash being none of a
		// comment's; and an argument that is none, as "", ends the line,
		// as in sbatch.
		`{"schedulerDirectives":"#SLURM -p gpu\n#SLURM -C ib"}`:        with(func(s *envSettings) { s.Partition, s.directives = "gpu", append(s.directives, "-C ib") }),
		`{"schedulerDirectives":"#SBATCH --constraint=\"a100|h100\""}`: with(func(s *envSettings) { s.directives = append(s.directives, "--constraint=a100|h100") }),
		`{"schedulerDirectives":"#SBATCH --comment='x#y' -C ib"}`:      with(func(s *envSettings) { s.directives = append(s.directives, "--comment=x#y -C ib") }),
		`{"schedulerDirectives":"#SBATCH --comment=a\\#b"}`:            with(func(s *envSettings) { s.directives = append(s.directives, "--comment=a#b") }),
		`{"schedulerDirectives":"#SBATCH -C ib \"\" --output=/tmp/x"}`: with(func(s *envSettings) { s.directives = append(s.directives, "-C ib") }),
		`{"schedulerDirectives":"#SBATCH -\"N\" '2'"}`:                 nodes(2),
		// What else a line gives stays a directive: in its long form where
		// some of it was taken, as a bundle's, and as it is where none was.
		`{"schedulerDirectives":"#SBATCH -N 2 -C ib -t 10"}`: with(func(s *envSettings) {
			s.Nodes, s.WalltimeSeconds, s.directives = 2, 600, append(s.directives, "--constraint=ib")
		}),
		`{"schedulerDirectives":"#SBATCH -ON2\n#SBATCH -C ib\n#SBATCH -n 2"}`: with(func(s *envSettings) {
			s.Nodes, s.directives = 2, []string{"--ntasks=2", "--overcommit", "-C ib"}
		}),
		// -k takes its value attached, as getopt_long reads an optional
		// one: -kN2 is --no-kill=N2, of which nothing is taken.
		`{"schedulerDirectives":"#SBATCH -kN2"}`: with(func(s *envSettings) { s.directives = append(s.directives, "-kN2") }),
	} {
		raw, err := SettingsFromParams("env", "debug", paramsOf(t, params))
		if err != nil {
			t.Errorf("%s: %v", params, err)
			continue
		}
		if got := decoded(t, raw); !reflect.DeepEqual(got, want) {
			t.Errorf("%s:\n got %+v\nwant %+v", params, got, want)
		}
	}
}

// TestDirectivesUnfolded checks that a groups.yaml member's directives
// fold nothing: one that sets what a setting does stays refused, as the
// member names its settings itself, --oversubscribe among them, whatever
// its exclusive; only a scheduler environment's are folded
// (SettingsFromParams).
func TestDirectivesUnfolded(t *testing.T) {
	t.Parallel()
	for directive, reason := range map[string]string{
		"-N 2": "nodes", "-p gpu": "partition", "-A proj": "account", "-q high": "qos", "--reservation=r1": "reservation",
		"--exclusive": "exclusive", "-t 10": "meridian", "-s": "exclusive", "--oversubscribe": "exclusive",
	} {
		_, err := new(Scheduler).Settings("m", jsontext.Value(`{"directives":["`+directive+`"]}`))
		if got := kindtest.Want(t, err, problems.SchedulerDirectiveRefused); got.Params["reason"] != reason {
			t.Errorf("%s: %v", directive, got.Params)
		}
	}
	_, err := new(Scheduler).Settings("m", jsontext.Value(`{"exclusive":false,"directives":["-s"]}`))
	kindtest.Want(t, err, problems.SchedulerDirectiveRefused)
	// --ntasks and --cpus-per-task, which set a job's cpu, stay directives.
	got, err := new(Scheduler).Settings("m", jsontext.Value(`{"directives":["-n 4","-c 2"]}`))
	if err != nil || len(got.Directives) != 2 || got.CPUsPerTask != 0 {
		t.Errorf("--ntasks and --cpus-per-task: %+v, %v", got, err)
	}
}

// TestTasksPerNode checks the most tasks a node of a member's job runs,
// as Slurm asks a node for their CPUs, as its directives set them, the
// last of each winning: --ntasks-per-node, or --tasks-per-node, though
// --ntasks is fewer, as Slurm 23.11 asks a node for all of them (its
// MinCPUsNode, which TestLiveCPUsPerTask checks); one, of a job of one
// task, or one that overcommits; or else --ntasks over the nodes, rounded
// up, where the member sets its nodes; or else none, for one, as of
// --ntasks without nodes, which Slurm can spread over more nodes.
func TestTasksPerNode(t *testing.T) {
	t.Parallel()
	for settings, want := range map[string]int{
		`{}`:                                                         0,
		`{"directives":["-C ib"]}`:                                   0,
		`{"directives":["-n 4"]}`:                                    0,
		`{"nodes":1,"directives":["-n 4"]}`:                          4,
		`{"nodes":2,"directives":["--ntasks=4"]}`:                    2,
		`{"nodes":2,"directives":["--ntasks=5"]}`:                    3,
		`{"nodes":4,"directives":["--ntasks=3"]}`:                    1,
		`{"nodes":2,"directives":["--ntasks=4","--ntasks=8"]}`:       4,
		`{"directives":["--ntasks-per-node=3","--ntasks=8"]}`:        3,
		`{"nodes":2,"directives":["--tasks-per-node=2"]}`:            2,
		`{"directives":["--ntasks-per-node=3 --ntasks-per-node=1"]}`: 1,
		`{"directives":["--ntasks-per-node=4","--ntasks=2"]}`:        4,
		`{"directives":["--ntasks-per-node=4","--ntasks=1"]}`:        1,
		`{"directives":["--ntasks-per-node=4 --overcommit"]}`:        1,
		`{"nodes":2,"directives":["-O","--ntasks=8"]}`:               1,
	} {
		got, err := new(Scheduler).Settings("m", jsontext.Value(settings))
		if err != nil || got.TasksPerNode != want {
			t.Errorf("%s: %+v, %v, want %d tasks a node", settings, got, err, want)
		}
	}
	// An environment's: its ntasks over its nodes.
	raw, err := SettingsFromParams("env", "debug", paramsOf(t, `{"numNodes":2,"ntasks":6}`))
	if got := decodedTasks(t, raw); err != nil || got != 3 {
		t.Errorf("an environment's tasks of a node: %d, %v", got, err)
	}
}

// decodedTasks returns the tasks of a node of raw, a member's settings.
func decodedTasks(t *testing.T, raw jsontext.Value) int {
	t.Helper()
	s, err := new(Scheduler).Settings("env", raw)
	if err != nil {
		t.Fatal(err)
	}
	return s.TasksPerNode
}
