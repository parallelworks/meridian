package local

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/parallelworks/meridian/backend"
	"github.com/parallelworks/meridian/compile"
	"github.com/parallelworks/meridian/internal/kindtest"
	"github.com/parallelworks/meridian/plan"
	"github.com/parallelworks/meridian/problems"
)

// configDir returns a config directory holding files, by name, each
// readable only by the user.
func configDir(t *testing.T, files map[string]string) string {
	t.Helper()
	dir := t.TempDir()
	for name, text := range files {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(text), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return dir
}

// testLogin is the login name load's config names its clusters' URIs by,
// in the place of the login name of the user who runs the test.
const testLogin = "alice"

// load loads the config of the files files, whose variables' environment
// is vars, as the user testLogin.
func load(t *testing.T, files map[string]string, vars map[string]string) *Config {
	t.Helper()
	c, err := LoadConfig(configDir(t, files), lookup(vars))
	if err != nil {
		t.Fatal(err)
	}
	c.user = Login{Name: testLogin}
	return c
}

// TestConfigLogin checks that a config names its clusters' URIs by the
// login name of the user who runs meridian, as PW_USER does.
func TestConfigLogin(t *testing.T) {
	c, err := LoadConfig(configDir(t, nil), lookup(nil))
	if err != nil {
		t.Fatal(err)
	}
	if want := UserLogin(); c.user.Name != want.Name || (c.user.Err == nil) != (want.Err == nil) {
		t.Errorf("the config's login is %+v, want %+v", c.user, want)
	}
}

func TestBuiltInLocalGroup(t *testing.T) {
	c := load(t, nil, nil)
	g, err := c.Group(t.Context(), LocalGroup)
	if err != nil {
		t.Fatal(err)
	}
	want := &backend.Group{Name: "local", Members: []backend.Member{{Name: "host", Backend: "local", Isolation: "host"}}}
	if !reflect.DeepEqual(g, want) {
		t.Errorf("the local group is %+v, want %+v", g, want)
	}
	if got := c.GroupNames(); !reflect.DeepEqual(got, []string{"local"}) {
		t.Errorf("GroupNames = %q, want only local", got)
	}
}

func TestGroupsFile(t *testing.T) {
	c := load(t, map[string]string{GroupsFile: `
gpu:
  members:
    - name: box
      backend: ssh
      settings: {port: 22, host: gpu1.example.com, options: {a: [1, "x"]}}
      isolation: podman
      resources: {cpu: 500m, memory: 1.5Gi, gpu: 2}
      max-walltime: 1d
      margin: 300
      default-timeout: 90s
    - name: cluster
      backend: slurm
      resources: {cpu: 4}
    - name: other
      backend: slurm
      settings: {partition: gpu, cpus-per-task: 8, relay: {network: 10.1.0.0/16, ports: 60001-63000}}
    - name: queue
      backend: pbs
      settings: {queue: workq}
local:
  members:
    - {name: podman, backend: local, isolation: podman}
`}, nil)
	g, err := c.Group(t.Context(), "gpu")
	if err != nil {
		t.Fatal(err)
	}
	want := &backend.Group{Name: "gpu", Members: []backend.Member{
		{
			Name: "box", Backend: "ssh", Isolation: "podman",
			Settings:           []byte(`{"host":"gpu1.example.com","options":{"a":[1,"x"]},"port":22}`),
			Resources:          backend.Resources{MilliCPU: 500, Memory: 3 << 29, GPU: 2},
			MaxWalltimeSeconds: 86400, MarginSeconds: 300, DefaultTimeoutSeconds: 90,
		},
		{Name: "cluster", Backend: "slurm", Resources: backend.Resources{MilliCPU: 4000}},
		{Name: "other", Backend: "slurm", Settings: []byte(`{"cpus-per-task":8,"partition":"gpu","relay":{"network":"10.1.0.0/16","ports":"60001-63000"}}`)},
		// A backend that isn't built checks none of its settings.
		{Name: "queue", Backend: "pbs", Settings: []byte(`{"queue":"workq"}`)},
	}}
	if !reflect.DeepEqual(g, want) {
		t.Errorf("group gpu is\n%+v, want\n%+v", g, want)
	}
	// A group the file defines replaces the built-in one.
	local, err := c.Group(t.Context(), "local")
	if err != nil {
		t.Fatal(err)
	}
	if len(local.Members) != 1 || local.Members[0].Isolation != "podman" {
		t.Errorf("the file's local group is %+v", local)
	}
	// Changing what Group gives changes nothing in the config.
	g.Members[0].Settings[0] = 'x'
	g.Members[1].Name = "changed"
	again, _ := c.Group(t.Context(), "gpu")
	if !reflect.DeepEqual(again, want) {
		t.Errorf("a change to what Group gave reached the config: %+v", again)
	}
}

// TestGroupsExample checks that docs/examples/groups.yaml is a groups
// file, whose slurm member's settings its backend takes.
func TestGroupsExample(t *testing.T) {
	text, err := os.ReadFile(filepath.Join("..", "..", "..", "..", "docs", "examples", GroupsFile))
	if err != nil {
		t.Fatal(err)
	}
	c := load(t, map[string]string{GroupsFile: string(text)}, nil)
	g, err := c.Group(t.Context(), "hpc")
	if err != nil || len(g.Members) != 2 || g.Members[0].Backend != "slurm" || g.Members[0].MaxWalltimeSeconds != 86400 {
		t.Errorf("the example's group hpc is %+v, %v", g, err)
	}
	// A job that asks for CPUs finds a member of hpc: cpus-per-task, which
	// rules such a job out, is a member's of a group of its own.
	for _, m := range g.Members {
		if strings.Contains(string(m.Settings), "cpus-per-task") {
			t.Errorf("the example's group hpc has cpus-per-task: %s", m.Settings)
		}
	}
	if g, err := c.Group(t.Context(), "hpc-tasks"); err != nil || len(g.Members) != 1 || !strings.Contains(string(g.Members[0].Settings), `"cpus-per-task":8`) {
		t.Errorf("the example's group hpc-tasks is %+v, %v", g, err)
	}
}

func TestGroupsFileRefuses(t *testing.T) {
	for name, tc := range map[string]struct {
		text string
		kind *problems.Kind
		line int
	}{
		"unknown key":       {"g:\n  members:\n    - {name: a, backend: local, colour: red}\n", problems.ConfigKeyUnknown, 3},
		"unknown group key": {"g:\n  members: []\n  priority: 1\n", problems.ConfigKeyUnknown, 3},
		"no members":        {"g:\n  members: []\n", problems.GroupEmpty, 1},
		"members not list":  {"g:\n  members: {name: a}\n", problems.ConfigWrongType, 2},
		"member not map":    {"g:\n  members:\n    - a\n", problems.ConfigWrongType, 3},
		"no name":           {"g:\n  members:\n    - {backend: local}\n", problems.MemberInvalid, 3},
		"bad backend":       {"g:\n  members:\n    - {name: a, backend: docker}\n", problems.MemberInvalid, 3},
		"two names":         {"g:\n  members:\n    - {name: a, backend: local}\n    - {name: a, backend: ssh}\n", problems.MemberRepeated, 4},
		"group name":        {"-g:\n  members:\n    - {name: a, backend: local}\n", problems.GroupNameInvalid, 1},
		"isolation":         {"g:\n  members:\n    - {name: a, backend: local, isolation: Pod Man}\n", problems.MemberInvalid, 3},
		"cpu":               {"g:\n  members:\n    - {name: a, backend: local, resources: {cpu: lots}}\n", problems.MemberInvalid, 3},
		"cpu hex":           {"g:\n  members:\n    - {name: a, backend: local, resources: {cpu: 0x10}}\n", problems.MemberInvalid, 3},
		"memory":            {"g:\n  members:\n    - {name: a, backend: local, resources: {memory: 8GB}}\n", problems.MemberInvalid, 3},
		"gpu":               {"g:\n  members:\n    - {name: a, backend: local, resources: {gpu: -1}}\n", problems.MemberInvalid, 3},
		"gpu text":          {"g:\n  members:\n    - {name: a, backend: local, resources: {gpu: one}}\n", problems.ConfigWrongType, 3},
		"walltime":          {"g:\n  members:\n    - {name: a, backend: local, max-walltime: 1.5s}\n", problems.MemberInvalid, 3},
		"walltime in parts": {"g:\n  members:\n    - {name: a, backend: local, max-walltime: 1h30m}\n", problems.MemberInvalid, 3},
		"margin of 0":       {"g:\n  members:\n    - {name: a, backend: local, margin: 0}\n", problems.MemberInvalid, 3},
		"settings":          {"g:\n  members:\n    - {name: a, backend: ssh, settings: [host]}\n", problems.ConfigWrongType, 3},
		"settings nan":      {"g:\n  members:\n    - {name: a, backend: ssh, settings: {weight: .nan}}\n", problems.MemberSettingsNotJSON, 3},
		"settings repeated": {"g:\n  members:\n    - {name: a, backend: ssh, settings: {host: a, host: b}}\n", problems.ConfigYAMLSyntax, 3},
		"repeated group":    {"g:\n  members:\n    - {name: a, backend: local}\ng:\n  members:\n    - {name: b, backend: local}\n", problems.ConfigKeyRepeated, 4},
		"repeated key":      {"g:\n  members:\n    - {name: a, backend: local, name: b}\n", problems.ConfigKeyRepeated, 3},
		"not yaml":          {"g: [", problems.ConfigYAMLSyntax, 0},
		"not a mapping":     {"- g\n", problems.ConfigNotMapping, 1},
		"two documents":     {"g:\n  members:\n    - {name: a, backend: local}\n---\nh: {}\n", problems.ConfigExtraDocument, 4},
		// A slurm member's settings are checked as its backend reads them,
		// at the key whose value it can't use.
		"slurm setting":     {"g:\n  members:\n    - name: a\n      backend: slurm\n      settings:\n        partition: debug\n        acount: x\n", problems.MemberSettingInvalid, 7},
		"slurm relay ports": {"g:\n  members:\n    - name: a\n      backend: slurm\n      settings:\n        relay:\n          ports: 0\n", problems.MemberSettingInvalid, 7},
		"slurm relay":       {"g:\n  members:\n    - name: a\n      backend: slurm\n      settings:\n        relay: 10.0.0.0/8\n", problems.MemberSettingInvalid, 6},
		// A directive it refuses, at the directive.
		"slurm directive":  {"g:\n  members:\n    - name: a\n      backend: slurm\n      settings:\n        directives:\n          - --comment=x\n          - --output=/tmp/o\n", problems.SchedulerDirectiveRefused, 8},
		"slurm directives": {"g:\n  members:\n    - name: a\n      backend: slurm\n      settings:\n        directives: [--comment=x, \"--comment=x  y\"]\n", problems.SchedulerDirectiveRefused, 6},
		// Two directives whose first 512 bytes, all a problem shows, are
		// alike: the line is the one refused.
		"slurm long directives": {"g:\n  members:\n    - name: a\n      backend: slurm\n      settings:\n        directives:\n          - --comment=xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx\n          - --comment=xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx y\n", problems.SchedulerDirectiveRefused, 8},
		// One refused beside a setting, at the directive.
		"slurm directive beside a setting": {"g:\n  members:\n    - name: a\n      backend: slurm\n      settings:\n        cpus-per-task: 2\n        directives:\n          - --comment=x\n          - -c 4\n", problems.SchedulerDirectiveRefused, 9},
		"slurm oversubscribe":              {"g:\n  members:\n    - name: a\n      backend: slurm\n      settings:\n        exclusive: true\n        oversubscribe: true\n", problems.MemberSettingInvalid, 7},
		"slurm cpus-per-task":              {"g:\n  members:\n    - name: a\n      backend: slurm\n      settings:\n        cpus-per-task: two\n", problems.MemberSettingInvalid, 6},
		"slurm directives type":            {"g:\n  members:\n    - name: a\n      backend: slurm\n      settings:\n        partition: debug\n        directives: --comment=x\n", problems.MemberSettingInvalid, 7},
	} {
		t.Run(name, func(t *testing.T) {
			dir := configDir(t, map[string]string{GroupsFile: tc.text})
			_, err := LoadConfig(dir, lookup(nil))
			p := kindtest.Want(t, err, tc.kind)
			if p.Params[problems.ParamFile] != filepath.Join(dir, GroupsFile) {
				t.Errorf("the problem's file is %v", p.Params[problems.ParamFile])
			}
			if line, _ := p.Params[problems.ParamLine].(int); line != tc.line {
				t.Errorf("the problem is at line %d, want %d", line, tc.line)
			}
		})
	}
	// Of two directives refused for different reasons, the problem names
	// the first, in their order, and is at its line, whichever is first.
	for _, tc := range []struct {
		directives, want string
		line             int
	}{
		{"          - -c 4\n          - --output=/tmp/o\n", "-c 4", 8},
		{"          - --output=/tmp/o\n          - -c 4\n", "--output=/tmp/o", 8},
		{"          - --comment=x\n          - --tres-per-task=cpu=2\n          - --output=/tmp/o\n", "--tres-per-task=cpu=2", 9},
	} {
		text := "g:\n  members:\n    - name: a\n      backend: slurm\n      settings:\n        cpus-per-task: 2\n        directives:\n" + tc.directives
		_, err := LoadConfig(configDir(t, map[string]string{GroupsFile: text}), lookup(nil))
		p := kindtest.Want(t, err, problems.SchedulerDirectiveRefused)
		if line, _ := p.Params[problems.ParamLine].(int); line != tc.line || p.Params["directive"] != tc.want {
			t.Errorf("%q: the problem names %v, at line %d, want %s at %d", tc.directives, p.Params["directive"], line, tc.want, tc.line)
		}
	}
}

func TestSourcesFile(t *testing.T) {
	c := load(t, map[string]string{SourcesFile: "gitlab-servers:\n  - git.example.com\n  - Git.Example.org\n  - git_1\n"}, nil)
	if got, want := c.GitLabServers(), []string{"git.example.com", "git.example.org", "git_1"}; !reflect.DeepEqual(got, want) {
		t.Errorf("GitLabServers = %q, want %q", got, want)
	}
	for text, want := range map[string][]string{"": nil, "gitlab-servers:\n": nil, "gitlab-servers: []\n": nil} {
		if got := load(t, map[string]string{SourcesFile: text}, nil).GitLabServers(); len(got) != len(want) {
			t.Errorf("%q: GitLabServers = %q", text, got)
		}
	}
	for name, tc := range map[string]struct {
		text string
		kind *problems.Kind
		line int
	}{
		"unknown key":   {"github-servers: [a.example.com]\n", problems.ConfigKeyUnknown, 1},
		"not a list":    {"gitlab-servers: a.example.com\n", problems.ConfigWrongType, 1},
		"not text":      {"gitlab-servers:\n  - {host: a}\n", problems.ConfigWrongType, 2},
		"a URL":         {"gitlab-servers:\n  - https://a.example.com\n", problems.GitLabServerInvalid, 2},
		"with userinfo": {"gitlab-servers:\n  - me@a.example.com\n", problems.GitLabServerInvalid, 2},
		"with a path":   {"gitlab-servers:\n  - a.example.com/x\n", problems.GitLabServerInvalid, 2},
		"an option":     {"gitlab-servers:\n  - -a.example.com\n", problems.GitLabServerInvalid, 2},
		// As a $host names a server, which ACTIVATE reads without one.
		"with a port":     {"gitlab-servers:\n  - a.example.com:8443\n", problems.GitLabServerInvalid, 2},
		"repeated key":    {"gitlab-servers: []\ngitlab-servers: []\n", problems.ConfigKeyRepeated, 2},
		"not a mapping":   {"- a.example.com\n", problems.ConfigNotMapping, 1},
		"an empty server": {"gitlab-servers:\n  - ''\n", problems.GitLabServerInvalid, 2},
	} {
		t.Run(name, func(t *testing.T) {
			dir := configDir(t, map[string]string{SourcesFile: tc.text})
			_, err := LoadConfig(dir, lookup(nil))
			p := kindtest.Want(t, err, tc.kind)
			if line, _ := p.Params[problems.ParamLine].(int); line != tc.line || p.Params[problems.ParamFile] != filepath.Join(dir, SourcesFile) {
				t.Errorf("the problem is at %v:%d, want line %d", p.Params[problems.ParamFile], line, tc.line)
			}
		})
	}
}

// TestSourcesWorkflows checks that sources.yaml's workflows map workflows
// a platform stores, each by its uses: as Normal reads it, to workflows in
// Git, as a step names one; and that a key that names no such workflow, or
// names one another key does, or a mapping to what a step's uses: can't
// name, is refused, where it is.
func TestSourcesWorkflows(t *testing.T) {
	c := load(t, map[string]string{SourcesFile: `gitlab-servers: [git.example.com]
workflows:
  marketplace/tools@v1.2: {uses: github/acme/flows@main, yaml: tools.yaml}
  marketplace/tools/{version}: {uses: "github/acme/flows@release-{version}", yaml: "flows/{version}/tools.yaml"}
  marketplace/tools: {uses: github/acme/flows@main, yaml: latest.yaml}
  workflow/nightly: {uses: gitlab/team/flows, host: git.example.com}
`}, nil)
	want := Workflows{
		"marketplace/tools/v1.2":      {Uses: "github/acme/flows@main", Path: "tools.yaml"},
		"marketplace/tools/{version}": {Uses: "github/acme/flows@release-{version}", Path: "flows/{version}/tools.yaml"},
		"marketplace/tools/latest":    {Uses: "github/acme/flows@main", Path: "latest.yaml"},
		"workflow/nightly":            {Uses: "gitlab/team/flows", Host: "git.example.com"},
	}
	got := c.Workflows()
	if !reflect.DeepEqual(got, want) {
		t.Errorf("Workflows = %+v, want %+v", got, want)
	}
	// Changing what Workflows gives changes nothing in the config.
	delete(got, "workflow/nightly")
	if again := c.Workflows(); len(again) != len(want) {
		t.Errorf("a change to what Workflows gave reached the config: %+v", again)
	}
	if got := load(t, map[string]string{SourcesFile: "workflows:\n"}, nil).Workflows(); len(got) != 0 {
		t.Errorf("an empty workflows: Workflows = %+v", got)
	}
	// The servers registered after the workflows, in the file, are theirs
	// too; and gitlab.com needs none.
	later := load(t, map[string]string{SourcesFile: "workflows:\n  workflow/a: {uses: gitlab/team/flows, host: Git.Example.com}\n  workflow/b: {uses: gitlab/team/flows}\ngitlab-servers: [git.example.com]\n"}, nil)
	if got := later.Workflows(); len(got) != 2 {
		t.Errorf("Workflows with the servers after them = %+v", got)
	}

	for name, tc := range map[string]struct {
		text string
		kind *problems.Kind
		line int
		what string
	}{
		"a key to Git":         {"workflows:\n  github/acme/flows: {uses: github/acme/flows}\n", problems.WorkflowMappingKeyInvalid, 2, ""},
		"a brace in a version": {"workflows:\n  marketplace/tools/{ver}: {uses: github/acme/flows}\n", problems.WorkflowMappingKeyInvalid, 2, ""},
		"a brace in a slug":    {"workflows:\n  marketplace/{version}/v1: {uses: github/acme/flows}\n", problems.WorkflowMappingKeyInvalid, 2, ""},
		"a saved template":     {"workflows:\n  workflow/{version}: {uses: github/acme/flows}\n", problems.WorkflowMappingKeyInvalid, 2, ""},
		"no slug":              {"workflows:\n  marketplace//v1: {uses: github/acme/flows}\n", problems.WorkflowMappingKeyInvalid, 2, ""},
		"no name":              {"workflows:\n  workflow/: {uses: github/acme/flows}\n", problems.WorkflowMappingKeyInvalid, 2, ""},
		// What a terminal would act on, or show otherwise, as a key begins
		// the location of each run of its workflow that status shows.
		"an escape":       {"workflows:\n  \"marketplace/a/v1\\e[31m\": {uses: github/acme/flows}\n", problems.WorkflowMappingKeyInvalid, 2, ""},
		"an 8-bit escape": {"workflows:\n  \"marketplace/a/v1\\x9b31m\": {uses: github/acme/flows}\n", problems.WorkflowMappingKeyInvalid, 2, ""},
		"an override":     {"workflows:\n  \"marketplace/a\\u202e/v1\": {uses: github/acme/flows}\n", problems.WorkflowMappingKeyInvalid, 2, ""},
		"a newline":       {"workflows:\n  \"workflow/x\\n\": {uses: github/acme/flows}\n", problems.WorkflowMappingKeyInvalid, 2, ""},
		"a separator":     {"workflows:\n  \"workflow/x\\u2028y\": {uses: github/acme/flows}\n", problems.WorkflowMappingKeyInvalid, 2, ""},
		// Two keys that name one workflow, as Normal reads them.
		"one version twice": {"workflows:\n  marketplace/tools@v1: {uses: github/acme/a}\n  marketplace/tools/v1: {uses: github/acme/b}\n", problems.WorkflowMappingRepeated, 3, ""},
		"the latest twice":  {"workflows:\n  marketplace/tools: {uses: github/acme/a}\n  marketplace/tools/latest: {uses: github/acme/b}\n", problems.WorkflowMappingRepeated, 3, ""},
		"one key twice":     {"workflows:\n  workflow/w: {uses: github/acme/a}\n  workflow/w: {uses: github/acme/b}\n", problems.ConfigKeyRepeated, 3, ""},
		"not a mapping":     {"workflows: [workflow/w]\n", problems.ConfigWrongType, 1, ""},
		"a mapping to text": {"workflows:\n  workflow/w: github/acme/flows\n", problems.ConfigWrongType, 2, ""},
		"an unknown key":    {"workflows:\n  workflow/w: {uses: github/acme/flows, path: w.yaml}\n", problems.ConfigKeyUnknown, 2, ""},
		"no uses":           {"workflows:\n  workflow/w: {yaml: w.yaml}\n", problems.WorkflowMappingInvalid, 2, "uses"},
		"a URL":             {"workflows:\n  workflow/w: {uses: \"https://github.com/acme/flows\"}\n", problems.WorkflowMappingInvalid, 2, "uses"},
		"credentials":       {"workflows:\n  workflow/w: {uses: \"github/me:token@acme/flows\"}\n", problems.WorkflowMappingInvalid, 2, "uses"},
		"a chain":           {"workflows:\n  workflow/w: {uses: marketplace/tools/v1}\n", problems.WorkflowMappingInvalid, 2, "platform"},
		"a file outside":    {"workflows:\n  workflow/w: {uses: github/acme/flows, yaml: ../w.yaml}\n", problems.WorkflowMappingInvalid, 2, "yaml"},
		"a server's port":   {"workflows:\n  workflow/w: {uses: gitlab/team/flows, host: \"git.example.com:8443\"}\n", problems.WorkflowMappingInvalid, 2, "host"},
		// A GitLab server must be registered, wherever in the file.
		"a server not registered": {"gitlab-servers: [git.example.com]\nworkflows:\n  workflow/w: {uses: gitlab/team/flows, host: other.example.com}\n", problems.WorkflowMappingInvalid, 3, "server"},
		"no servers registered":   {"workflows:\n  workflow/w: {uses: gitlab/team/flows, host: git.example.com}\n", problems.WorkflowMappingInvalid, 2, "server"},
		// A version template is a slug's mapping's, and only in its yaml
		// and its revision; and what it gives is checked as a step's.
		"a template of one version": {"workflows:\n  workflow/w: {uses: github/acme/flows, yaml: \"{version}.yaml\"}\n", problems.WorkflowMappingInvalid, 2, "template"},
		"a template's repository":   {"workflows:\n  marketplace/t/{version}: {uses: \"github/acme/{version}\"}\n", problems.WorkflowMappingInvalid, 2, "template"},
		"a template's server":       {"workflows:\n  marketplace/t/{version}: {uses: gitlab/team/flows, host: \"{version}.example.com\"}\n", problems.WorkflowMappingInvalid, 2, "template"},
		"a template's file outside": {"workflows:\n  marketplace/t/{version}: {uses: github/acme/flows, yaml: \"{version}/../../w.yaml\"}\n", problems.WorkflowMappingInvalid, 2, "yaml"},
		"a template's revision":     {"workflows:\n  marketplace/t/{version}: {uses: \"github/acme/flows@{version}..x\"}\n", problems.WorkflowMappingInvalid, 2, "uses"},
	} {
		t.Run(name, func(t *testing.T) {
			dir := configDir(t, map[string]string{SourcesFile: tc.text})
			_, err := LoadConfig(dir, lookup(nil))
			p := kindtest.Want(t, err, tc.kind)
			if line, _ := p.Params[problems.ParamLine].(int); line != tc.line || p.Params[problems.ParamFile] != filepath.Join(dir, SourcesFile) {
				t.Errorf("the problem is at %v:%d, want line %d", p.Params[problems.ParamFile], line, tc.line)
			}
			if tc.what != "" && p.Params["what"] != tc.what {
				t.Errorf("the problem is of the mapping's %v, want %s", p.Params["what"], tc.what)
			}
		})
	}
}

// TestSourcesExample checks that the example file in the docs is a sources
// file that gives what its comments say.
func TestSourcesExample(t *testing.T) {
	text, err := os.ReadFile(filepath.Join("..", "..", "..", "..", "docs", "examples", SourcesFile))
	if err != nil {
		t.Fatal(err)
	}
	c := load(t, map[string]string{SourcesFile: string(text)}, nil)
	if got := c.GitLabServers(); !reflect.DeepEqual(got, []string{"git.example.com"}) {
		t.Errorf("the example's GitLab servers are %q", got)
	}
	want := Workflows{
		"marketplace/tools/v1.2":      {Uses: "github/acme/flows@main", Path: "flows/tools.yaml"},
		"marketplace/tools/{version}": {Uses: "github/acme/flows@release-{version}", Path: "flows/tools.yaml"},
		"marketplace/tools/latest":    {Uses: "github/acme/flows@main", Path: "flows/tools.yaml"},
		"workflow/nightly":            {Uses: "gitlab/team/pipelines", Path: "nightly.yaml", Host: "git.example.com"},
	}
	if got := c.Workflows(); !reflect.DeepEqual(got, want) {
		t.Errorf("the example's workflows are %+v, want %+v", got, want)
	}
}

func TestConfigFilesOthersCanChange(t *testing.T) {
	for _, tc := range []struct {
		file string
		mode os.FileMode
		kind *problems.Kind
	}{
		{GroupsFile, 0o644, nil},
		{GroupsFile, 0o664, problems.FileChangeable},
		{GroupsFile, 0o646, problems.FileChangeable},
		{VariablesFile, 0o600, nil},
		{VariablesFile, 0o640, problems.FileNotPrivate},
		{VariablesFile, 0o604, problems.FileNotPrivate},
		{SourcesFile, 0o644, nil},
		{SourcesFile, 0o664, problems.FileChangeable},
		{ClustersFile, 0o644, nil},
		{ClustersFile, 0o664, problems.FileChangeable},
		{ClustersFile, 0o646, problems.FileChangeable},
	} {
		dir := configDir(t, map[string]string{tc.file: "{}\n"})
		path := filepath.Join(dir, tc.file)
		if err := os.Chmod(path, tc.mode); err != nil {
			t.Fatal(err)
		}
		_, err := LoadConfig(dir, lookup(nil))
		if tc.kind == nil {
			if err != nil {
				t.Errorf("LoadConfig with %s at %04o: %v", tc.file, tc.mode, err)
			}
			continue
		}
		p := kindtest.Want(t, err, tc.kind)
		if p.Params["path"] != path || p.Params["mode"] != fmt.Sprintf("%04o", tc.mode) {
			t.Errorf("the problem's params are %v", p.Params)
		}
	}
}

// TestConfigDirOthersCanChange checks that a config directory others can
// change is refused, since they could replace the files in it.
func TestConfigDirOthersCanChange(t *testing.T) {
	dir := configDir(t, map[string]string{GroupsFile: "{}\n"})
	if err := os.Chmod(dir, 0o777); err != nil {
		t.Fatal(err)
	}
	_, err := LoadConfig(dir, lookup(nil))
	kindtest.Want(t, err, problems.PathUnsafe)
}

// TestConfigFileLink checks that a config file isn't read through a
// symbolic link at its path, while the config directory can be a link.
func TestConfigFileLink(t *testing.T) {
	var target string
	for _, name := range []string{GroupsFile, SourcesFile, ClustersFile} {
		target = configDir(t, map[string]string{name: "{}\n"})
		dir := t.TempDir()
		if err := os.Symlink(filepath.Join(target, name), filepath.Join(dir, name)); err != nil {
			t.Fatal(err)
		}
		_, err := LoadConfig(dir, lookup(nil))
		kindtest.Want(t, err, problems.FileNotRegular)
	}
	link := filepath.Join(t.TempDir(), "config")
	if err := os.Symlink(target, link); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadConfig(link, lookup(nil)); err != nil {
		t.Errorf("a config directory that is a link: %v", err)
	}
}

func TestConfigFIFO(t *testing.T) {
	dir := t.TempDir()
	if err := mkfifo(filepath.Join(dir, GroupsFile)); err != nil {
		t.Skipf("can't make a FIFO: %v", err)
	}
	_, err := LoadConfig(dir, lookup(nil))
	kindtest.Want(t, err, problems.FileNotRegular)
}

func TestPlatformGroupsNotFound(t *testing.T) {
	c := load(t, nil, nil)
	if _, err := c.Group(t.Context(), "gpu"); !errors.Is(err, compile.ErrNotFound) {
		t.Errorf("Group of an unknown group: %v", err)
	}
	if _, err := c.Environment(t.Context(), plan.Environment{Cluster: "c", Name: "e"}); !errors.Is(err, compile.ErrNotFound) {
		t.Errorf("Environment: %v", err)
	}
	if _, err := c.ComputeTarget(t.Context(), plan.ComputeTarget{Mode: "login"}); !errors.Is(err, compile.ErrNotFound) {
		t.Errorf("ComputeTarget: %v", err)
	}
}

func TestResolveInput(t *testing.T) {
	c := load(t, map[string]string{GroupsFile: "gpu:\n  members:\n    - {name: a, backend: ssh}\n"}, nil)
	for _, name := range []string{"gpu", "local"} {
		if v, err := c.ResolveInput(t.Context(), "execution-groups", nil, name, false); err != nil || v != name {
			t.Errorf("ResolveInput(%s) = %v, %v", name, v, err)
		}
	}
	_, err := c.ResolveInput(t.Context(), "execution-groups", nil, "cpu", false)
	p := kindtest.Want(t, err, problems.ExecutionGroupUnknown)
	if p.Params["value"] != `"cpu"` || p.Params["groups"] != `"gpu", "local"` {
		t.Errorf("ResolveInput of an unknown group: %v, want the groups listed", p.Params)
	}
	_, err = c.ResolveInput(t.Context(), "execution-groups", nil, 3, false)
	if p := kindtest.Want(t, err, problems.ExecutionGroupUnknown); p.Params["value"] != "3" {
		t.Errorf("ResolveInput of a number: %v", p.Params)
	}
	if _, err := c.ResolveInput(t.Context(), "region", nil, "us-east-1", false); !errors.Is(err, compile.ErrInputType) {
		t.Errorf("ResolveInput of a type it doesn't provide: %v", err)
	}
}

// TestResolveInputPassesNamesThrough checks that each input type whose
// value is a name, a scheduler's, a Kubernetes cluster's or an
// organization group's, gives its value as it was given, as format 1
// does: a name, "", or a mapping, as a run passes the value it has to a
// workflow it calls; and refuses any other value as input_not_text, as
// the bug fix to format 1 does (docs/design.md, Bug fixes to format 1).
func TestResolveInputPassesNamesThrough(t *testing.T) {
	c := load(t, nil, nil)
	mapping := map[string]any{"name": "debug"}
	for _, typ := range []string{
		"slurm-partitions", "slurm-accounts", "slurm-qos", "pbs-queues",
		"kubernetes-clusters", "kubernetes-namespaces", "kubernetes-pvc",
		"organization-groups",
	} {
		for _, v := range []any{"debug", "", "gpu,debug", mapping} {
			for _, called := range []bool{false, true} {
				if got, err := c.ResolveInput(t.Context(), typ, nil, v, called); err != nil || !reflect.DeepEqual(got, v) {
					t.Errorf("ResolveInput(%s, %v), called %v = %v, %v, want it as it is", typ, v, called, got, err)
				}
			}
		}
		for v, shown := range map[any]string{int64(3): "3", true: "true"} {
			_, err := c.ResolveInput(t.Context(), typ, nil, v, false)
			if p := kindtest.Want(t, err, problems.InputNotText); p.Params["value"] != shown {
				t.Errorf("ResolveInput(%s, %v): %v", typ, v, p.Params)
			}
		}
		// A list too, whatever multi says: multi is read for none of these
		// types.
		for _, def := range []map[string]any{nil, {"multi": true}} {
			_, err := c.ResolveInput(t.Context(), typ, def, []any{"debug"}, false)
			if p := kindtest.Want(t, err, problems.InputNotText); p.Params["value"] != `["debug"]` {
				t.Errorf("ResolveInput(%s) of a list with %v: %v", typ, def, p.Params)
			}
		}
	}
}

func TestCancelledContext(t *testing.T) {
	c := load(t, nil, nil)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := c.Group(ctx, LocalGroup); err == nil {
		t.Error("Group answered a cancelled context")
	}
	if _, err := c.Read(ctx, []string{"org"}, false); err == nil {
		t.Error("Read answered a cancelled context")
	}
}
