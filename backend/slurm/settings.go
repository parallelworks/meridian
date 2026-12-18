package slurm

import (
	"bytes"
	"encoding/json/jsontext"
	jsonv2 "encoding/json/v2"
	"maps"
	"net/netip"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"github.com/parallelworks/meridian/backend/batch"
	"github.com/parallelworks/meridian/plan"
	"github.com/parallelworks/meridian/problems"
)

// namePattern is a partition's, an account's, a QoS's, a reservation's or
// a GPU type's name: what Slurm's names hold, and never a comma or a
// colon, which would make an option of one name a list, or a gres more
// than one.
var namePattern = regexp.MustCompile(`^[A-Za-z0-9_.-]{1,256}$`)

// maxWalltime is the longest walltime a member can fix.
const maxWalltime = 366 * 24 * 60 * 60

// Settings decodes a member's settings: partition, account, qos,
// reservation and gpu-type, names as Slurm's are; host, a host's name
// (validHost); nodes and cpus-per-task, whole numbers of at least 1;
// exclusive and oversubscribe, true or false, never both true; walltime, a duration as a job's timeout: is written; relay, a
// mapping of network, a private network in CIDR notation, and ports, a port
// or a range of them, as 60001-63000; and directives, a list of sbatch's
// options, each as a command line gives them (directives). A key it
// doesn't take, a value of another type, or one it can't use is
// member_setting_invalid, of the first such key, as they sort, relay's as
// relay.network and relay.ports; and a directive sbatch would read
// otherwise than as an option a member can give it, or that sets the CPUs
// of a task beside cpus-per-task (setsCPUsPerTask),
// scheduler_directive_refused.
func (*Scheduler) Settings(member string, raw jsontext.Value) (*batch.Settings, error) {
	s := new(batch.Settings)
	if len(bytes.TrimSpace(raw)) == 0 || string(bytes.TrimSpace(raw)) == "null" {
		return s, nil
	}
	invalid := func(key, reason string) error {
		return problems.MemberSettingInvalid.Problem(problems.Params{"member": member, "key": key, "reason": reason})
	}
	var keys map[string]jsontext.Value
	if err := jsonv2.Unmarshal(raw, &keys); err != nil {
		return nil, invalid("settings", "type")
	}
	for _, key := range slices.Sorted(maps.Keys(keys)) {
		v := keys[key]
		text := func(dst *string, valid func(string) bool) error {
			if err := jsonv2.Unmarshal(v, dst); err != nil {
				return invalid(key, "type")
			}
			if !valid(*dst) {
				return invalid(key, "value")
			}
			return nil
		}
		var err error
		switch key {
		case "host":
			err = text(&s.Host, validHost)
		case "partition":
			err = text(&s.Partition, namePattern.MatchString)
		case "account":
			err = text(&s.Account, namePattern.MatchString)
		case "qos":
			err = text(&s.QOS, namePattern.MatchString)
		case "reservation":
			err = text(&s.Reservation, namePattern.MatchString)
		case "gpu-type":
			err = text(&s.GPUType, namePattern.MatchString)
		case "nodes":
			if jsonv2.Unmarshal(v, &s.Nodes) != nil {
				err = invalid(key, "type")
			} else if s.Nodes < 1 {
				err = invalid(key, "value")
			}
		case "exclusive":
			if jsonv2.Unmarshal(v, &s.Exclusive) != nil {
				err = invalid(key, "type")
			}
		case "oversubscribe":
			if jsonv2.Unmarshal(v, &s.Oversubscribe) != nil {
				err = invalid(key, "type")
			}
		case "cpus-per-task":
			if jsonv2.Unmarshal(v, &s.CPUsPerTask) != nil {
				err = invalid(key, "type")
			} else if s.CPUsPerTask < 1 {
				err = invalid(key, "value")
			}
		case "walltime":
			err = walltime(v, &s.WalltimeSeconds, invalid)
		case "relay":
			err = relay(v, &s.Relay, invalid)
		case "directives":
			// cpus-per-task, which sorts before it, is read by then.
			s.Directives, err = directives(member, v, s.CPUsPerTask, invalid)
		default:
			err = invalid(key, "unknown")
		}
		if err != nil {
			return nil, err
		}
	}
	s.TasksPerNode = tasksPerNode(s)
	// sbatch, from 23.11, won't take --oversubscribe beside --exclusive,
	// in either order (TestLiveExclusive), and Meridian refuses the two on
	// every release.
	if s.Exclusive && s.Oversubscribe {
		return nil, invalid("oversubscribe", "exclusive")
	}
	return s, nil
}

// tasksPerNode returns the most tasks a node of a job of s runs, of
// whose CPUs, cpus-per-task each, Slurm asks a node, as its directives
// set them, the last of each winning, as slurmctld sizes a node's least
// CPUs (pn_min_cpus, of _copy_job_desc_to_job_record, alike from 21.08 to
// 24.11): --ntasks-per-node, or --tasks-per-node, its other name, though
// --ntasks is fewer, as Slurm asks a node for all of them (TestLiveCPUsPerTask);
// but one, where the job has one task, or overcommits, of which Slurm
// asks a node for one task's CPUs; or else, where the member sets its
// nodes, --ntasks over them, rounded up, as some node runs at least as
// many as the others share, and one where there are fewer tasks than
// nodes, which sbatch then gives the job only as many of as it has tasks;
// or else 0, for one, as of --ntasks without nodes, which slurmctld can
// spread over as many nodes as it takes, asking each for one task's CPUs.
func tasksPerNode(s *batch.Settings) int {
	perNode, ntasks, overcommit := 0, 0, false
	for _, d := range s.Directives {
		for _, a := range d.Args {
			name, value, _ := strings.Cut(a, "=")
			if name == "--overcommit" {
				overcommit = true
				continue
			}
			n, err := strconv.Atoi(value)
			if err != nil || n < 1 {
				continue
			}
			switch name {
			case "--ntasks-per-node", "--tasks-per-node":
				perNode = n
			case "--ntasks":
				ntasks = n
			}
		}
	}
	switch {
	case overcommit, perNode > 0 && ntasks == 1:
		return 1
	case perNode > 0 || ntasks == 0:
		return perNode
	}
	if s.Nodes == 0 {
		return 0
	}
	return (ntasks + s.Nodes - 1) / s.Nodes
}

// setsCPUsPerTask returns scheduler_directive_refused, of reason
// cpus-per-task, for the first option of the directive d of member that
// sets the CPUs of a task, where the member's cpus-per-task does:
// cpus-per-task, which the setting's own, given after it, would override;
// cpus-per-gpu, which sbatch won't take beside it; and a tres-per-task of
// cpu, which sbatch 24.11 won't take beside it ("You can not have
// --tres-per-task=cpu= and --cpus-per-task"); or nil for none.
func setsCPUsPerTask(member string, d batch.Directive, cpusPerTask int) error {
	if cpusPerTask == 0 {
		return nil
	}
	for _, a := range d.Args {
		name, value, _ := strings.Cut(a, "=")
		if name == "--cpus-per-task" || name == "--cpus-per-gpu" || name == "--tres-per-task" && tresCPU(value) {
			return problems.SchedulerDirectiveRefused.Problem(problems.Params{"member": member, "directive": batch.Said(d.Text), "option": name, "reason": "cpus-per-task"})
		}
	}
	return nil
}

// tresCPU reports whether a tres-per-task's list names cpu, as cpu=4 or
// cpu:4, in any case.
func tresCPU(list string) bool {
	for item := range strings.SplitSeq(list, ",") {
		typ, _, _ := strings.Cut(item, "=")
		typ, _, _ = strings.Cut(typ, ":")
		if strings.EqualFold(strings.TrimSpace(typ), "cpu") {
			return true
		}
	}
	return false
}

// directives decodes a member's directives: a list of at most
// maxDirectives texts, each sbatch's options as a command line gives
// them, split on spaces (validDirective), which parseDirective reads; or
// member_setting_invalid for a list that isn't one, or
// scheduler_directive_refused for the first directive it refuses, in
// their order, one that sets the CPUs of a task beside the member's
// cpusPerTask among them (setsCPUsPerTask), so that the problem's
// directive is the first refused, whatever why.
func directives(member string, v jsontext.Value, cpusPerTask int, invalid func(key, reason string) error) ([]batch.Directive, error) {
	var texts []string
	if err := jsonv2.Unmarshal(v, &texts); err != nil {
		return nil, invalid("directives", "type")
	}
	if len(texts) > maxDirectives || slices.ContainsFunc(texts, func(d string) bool { return !validDirective(d) }) {
		return nil, invalid("directives", "value")
	}
	out := make([]batch.Directive, 0, len(texts))
	for _, text := range texts {
		d, err := parseDirective(member, text)
		if err == nil {
			err = setsCPUsPerTask(member, d, cpusPerTask)
		}
		if err != nil {
			return nil, err
		}
		out = append(out, d)
	}
	return out, nil
}

// walltime decodes a walltime: a number or text, as a job's timeout: is
// written (plan.ParseDuration), greater than 0 and at most maxWalltime.
func walltime(v jsontext.Value, dst *int64, invalid func(key, reason string) error) error {
	var d any
	if err := jsonv2.Unmarshal(v, &d); err != nil {
		return invalid("walltime", "type")
	}
	switch d.(type) {
	case float64, string:
	default:
		return invalid("walltime", "type")
	}
	n, ok := plan.ParseDuration(d)
	if !ok || n <= 0 || n > maxWalltime {
		return invalid("walltime", "value")
	}
	*dst = n
	return nil
}

// relay decodes a member's relay: network, a network in CIDR notation all
// of whose addresses are private (batch.IsPrivate), as 10.1.0.0/16; and ports, a port, or a
// range of them, as 60001-63000, from 1 to 65535.
func relay(v jsontext.Value, dst *batch.Relay, invalid func(key, reason string) error) error {
	var keys map[string]jsontext.Value
	if err := jsonv2.Unmarshal(v, &keys); err != nil {
		return invalid("relay", "type")
	}
	for _, key := range slices.Sorted(maps.Keys(keys)) {
		v := keys[key]
		switch key {
		case "network":
			var text string
			if err := jsonv2.Unmarshal(v, &text); err != nil {
				return invalid("relay.network", "type")
			}
			p, err := netip.ParsePrefix(text)
			if err != nil || !private(p) {
				return invalid("relay.network", "value")
			}
			dst.Network = p.Masked()
		case "ports":
			var d any
			if err := jsonv2.Unmarshal(v, &d); err != nil {
				return invalid("relay.ports", "type")
			}
			var text string
			switch d := d.(type) {
			case float64:
				text = strconv.FormatFloat(d, 'f', -1, 64)
			case string:
				text = d
			default:
				return invalid("relay.ports", "type")
			}
			first, last, ok := PortRange(text)
			if !ok || first == 0 {
				return invalid("relay.ports", "value")
			}
			dst.FirstPort, dst.LastPort = first, last
		default:
			return invalid("relay."+key, "unknown")
		}
	}
	return nil
}

// private reports whether every address of p is private: its first and
// its last are.
func private(p netip.Prefix) bool {
	p = p.Masked()
	first := p.Addr()
	last := first.AsSlice()
	for i := p.Bits(); i < len(last)*8; i++ {
		last[i/8] |= 0x80 >> (i % 8)
	}
	end, _ := netip.AddrFromSlice(last)
	return batch.IsPrivate(first) && batch.IsPrivate(end)
}

// PortRange reads a port, or a range of them, as 60001-63000 or as
// Slurm's SrunPortRange gives it: the first and the last, from 1 to 65535,
// the first no greater than the last; and 0-0, which is none, as 0, 0.
func PortRange(s string) (first, last int, ok bool) {
	lo, hi, found := strings.Cut(strings.TrimSpace(s), "-")
	if !found {
		hi = lo
	}
	first, err1 := strconv.Atoi(lo)
	last, err2 := strconv.Atoi(hi)
	switch {
	case err1 != nil, err2 != nil, strconv.Itoa(first) != lo, strconv.Itoa(last) != hi:
		return 0, 0, false
	case first == 0 && last == 0:
		return 0, 0, true
	case first < 1, last > 65535, first > last:
		return 0, 0, false
	}
	return first, last, true
}

// hostPattern is a login node as clusters.yaml names a cluster's host: an
// alias that ssh resolves, or a host's name or address, with no port, and
// nothing ssh or a shell could read as more, a leading - among it. A login
// node that needs a port, a user to log in as, a jump host or an IPv6
// address is an alias the user's ssh_config defines.
var hostPattern = regexp.MustCompile(`^[A-Za-z0-9_][A-Za-z0-9._-]*$`)

// validHost reports whether host names a login node (hostPattern), in at
// most 256 bytes.
func validHost(host string) bool {
	return len(host) <= 256 && hostPattern.MatchString(host)
}
