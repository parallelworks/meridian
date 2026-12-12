// Package hostproto is the protocol of meridian host, the hidden command
// through which a coordinator drives a backend on another host, over a
// channel it opens there, such as an SSH exec session: the ssh backend's
// helper on the host. It drives the local backend (backend/local) for a
// member of the ssh backend, and a scheduler's Driver (backend/batch) for
// a member of the slurm backend whose login node the host is, by
// Member.Backend.
//
// # Framing
//
// The coordinator runs meridian host with one argument, the operation, one
// of the Op constants, and nothing secret in its arguments or its
// environment. Each message is one JSON object on a line of its own, in
// UTF-8, on the helper's standard input and output:
//
//  1. The helper first keeps the user's other processes out of its memory,
//     as meridian run does (internal/harden), then writes a Message with
//     Ready set, and its Protocol. One that can't writes a Message with its
//     Problem instead, and exits, as one asked for an operation it doesn't
//     have, as a newer coordinator's, does without hardening itself
//     (arguments_invalid).
//  2. Only once it has read Ready, and checked that Protocol is the one it
//     speaks, does the coordinator write the Request: for place, with the
//     attempt's bootstrap token, which so reaches the helper only once the
//     helper is hardened, and never through its arguments or environment.
//  3. The helper does the operation, writes a Message with what it gives,
//     its Problem, or its Error, and exits: 0 for a Message without
//     either, and 2 for one with either.
//
// A Problem says what is wrong with the member, or with what was asked,
// as a backend.Driver's problem does: the coordinator records it. An Error
// says the helper couldn't answer: the coordinator tries again, as for a
// Driver's error that isn't a problem. A Message never holds both.
//
// # Versions
//
// Version is the protocol's. The coordinator puts its own binary on the
// host, or the same release's for the host's system, and checks, from
// hello, the helper's Meridian version, so a helper and its coordinator
// speak the same version; before it sends anything secret, it checks
// Ready's Protocol, so that a helper of another version, as one a host
// kept from an older release, is never driven. So a version may add
// members and operations, and change what one means, as version 2 lets
// hello's Detach be "": a coordinator and a helper of different versions
// never speak.
//
// Version 2 adds, for a scheduler's member: status, which checks many
// placements in one session; Request's Scope and Placements, and
// Message's Scope and Statuses; Member.Settings, but host; Status's
// Problem; Paths' Batch; and Hello's DetachProblem, as hello no longer
// fails where the host can't start a worker detached; and relay, with
// Request's and Message's Relay, and Endpoint's AddressFile.
//
// # A scheduler's member
//
// A scheduler's Driver on the host speaks of a job by the scheduler's own
// ID and the name of the cluster it is on, its scope, as the scheduler
// says it (backend/batch's Ref): the coordinator names placements with a
// key that never leaves it. place and find say the scope the job is on;
// status, cancel and forget are given it, in Scope, and refuse a job of
// another than the helper's scheduler reaches
// (scheduler_placement_elsewhere); and status says it too, with each
// job's answer, which names the job, or, asked about none, only says
// which it reaches. A scheduler's member's placements are checked with
// status, never check.
//
// # The relay
//
// relay is the one operation that doesn't end once it has answered. The
// coordinator forwards a socket in the host's sockets directory over its
// SSH connection, and asks relay, in a session of the same connection, to
// listen for the workers of a scheduler's member whose login node the host
// is, on the host's private addresses, and to pass each connection on to
// the socket (backend/batch's Relayer). Once it listens, and has written
// where to the members' address file, it writes a Message with Relay set,
// which says where; then it runs until its standard input ends, as when
// the coordinator closes it, or the connection ends, or until it can't go
// on, as when the socket doesn't answer: then it writes a Message with its
// Problem or its Error, and exits 2. Either way, it removes the address
// file as it ends, if it is still its own. Its request holds nothing
// secret: the member, the socket's path, and the members' key, which
// names their address file, and the server's name their workers ask for.
package hostproto

import (
	"time"

	"github.com/parallelworks/foundation/problem"

	"github.com/parallelworks/meridian/backend"
)

// Version is the protocol's version.
const Version = 2

// The operations, one for each of a backend.Driver's calls, with hello,
// which says what the host is, and status, which checks a scheduler's
// placements at once.
const (
	OpHello  = "hello"
	OpProbe  = "probe"
	OpPlace  = "place"
	OpFind   = "find"
	OpCheck  = "check"
	OpCancel = "cancel"
	OpForget = "forget"
	OpStatus = "status"
	OpRelay  = "relay"
)

// Ops are the operations, in the order the protocol documents them.
var Ops = []string{OpHello, OpProbe, OpPlace, OpFind, OpCheck, OpCancel, OpForget, OpStatus, OpRelay}

// MaxPlacements is the most placements a status asks about: as many as a
// scheduler's Driver asks its queue about in one command, so that a
// session asks it once, in a Request of about 100 KiB, well within
// MaxRequest. A coordinator that watches more on a host asks in as many
// sessions as it takes.
const MaxPlacements = 500

// MaxRequest is the most bytes of a Request the helper reads.
const MaxRequest = 1 << 20

// MaxSocketsDir is the longest Paths.Sockets is, in bytes, and
// MaxSocketName the longest name of a socket in it, so that a socket's
// path, the directory, a slash and its name, fits the address of a Unix
// socket on every system the worker runs on: 104 bytes on macOS and the
// BSDs, the NUL that ends it among them, and 108 on Linux.
const (
	MaxSocketsDir = 64
	MaxSocketName = 38
)

// A Request is what the coordinator asks of the helper, once it is ready.
// Each operation reads its own members, and refuses a Request without
// them: Member for each but hello; Demand for probe; Place for place;
// Attempt for find; Placement for check, cancel and forget, and, for a
// scheduler's member, Scope; for status, Placements, and Scope where
// there are any; and, for relay, Relay. A scheduler's member's placements are checked with
// status, never check, which only an ssh member's are; and status and
// relay are a scheduler's member's alone.
//
// Member is the member as the coordinator has it, but the ssh backend's
// settings, format 1's ssh: keys, which name the host and its logins, and
// can come from a password, and which the local backend doesn't read; and,
// of a scheduler's member, its host setting, which names the login node,
// for the coordinator alone. Status reads only its backend: the
// placements it asks about can be several members'.
type Request struct {
	Member    *backend.Member    `json:"member,omitzero"`
	Demand    *Demand            `json:"demand,omitzero"`
	Place     *Place             `json:"place,omitzero"`
	Attempt   string             `json:"attempt,omitempty"`
	Placement *backend.Placement `json:"placement,omitzero"`
	// Scope is the cluster, as the helper's scheduler names it, that the
	// placements asked about are on, whose IDs are the scheduler's own.
	Scope string `json:"scope,omitempty"`
	// Placements are those status asks about, at most MaxPlacements.
	Placements []Job `json:"placements,omitzero"`
	// Relay is what relay passes connections on to, and for whom.
	Relay *Relay `json:"relay,omitzero"`
}

// A Relay is what relay is asked: Socket, the path of the socket the
// coordinator forwards in the host's sockets directory, which it passes
// connections on to; and Key, the key of the members whose workers it
// listens for, which names their address file in Paths.Batch's relays/,
// and the server's name their workers' TLS asks for, by which it tells
// their connections from others' (backend/batch's ValidMemberKey and
// RelayName).
type Relay struct {
	Socket string `json:"socket"`
	Key    string `json:"key"`
}

// A Listening is what relay says once it listens: the addresses, hosts
// and ports, it listens at, as the address file says them.
type Listening struct {
	Addresses []string `json:"addresses"`
}

// A Job is a scheduler's job status asks about: its attempt, and the
// scheduler's own ID; with when the helper's checks first found it gone
// without its records, and pending for a reason that won't clear, as the
// last status said them, from which its grace, and its wait to be
// withdrawn, count, since each session is a process of its own.
type Job struct {
	Attempt string    `json:"attempt"`
	ID      string    `json:"id"`
	Ended   time.Time `json:"ended,omitzero"`
	Stuck   time.Time `json:"stuck,omitzero"`
}

// A Demand is a backend.Demand, what a job asks a member for, with the
// attempts that are parked (backend.Demand.Parked), and whether it calls a
// workflow, which a batch scheduler's member refuses: every field but
// Tries, which the coordinator counts, and the helper doesn't read.
type Demand struct {
	Resources      backend.Resources `json:"resources,omitzero"`
	TimeoutSeconds int64             `json:"timeoutSeconds,omitzero"`
	Parked         []string          `json:"parked,omitzero"`
	CallsWorkflow  bool              `json:"callsWorkflow,omitzero"`
}

// DemandOf is the Demand that says d.
func DemandOf(d backend.Demand) *Demand {
	return &Demand{Resources: d.Resources, TimeoutSeconds: d.TimeoutSeconds, Parked: d.Parked, CallsWorkflow: d.CallsWorkflow}
}

// A Place is a backend.PlaceRequest, with the run's and the store's IDs,
// which name the run's directory on the host: for a child run, its root's,
// Root, with the child's Path in it (backend.PlaceRequest.Root and Path).
type Place struct {
	Attempt string `json:"attempt"`
	Name    string `json:"name,omitempty"`
	// Coordinator is where the worker reaches the coordinator from the
	// host: the forwarded socket's path there; or, for a scheduler's
	// member, its relay's address file, in Paths.Batch's relays/, which
	// the job's node reads.
	Coordinator    Endpoint          `json:"coordinator"`
	BootstrapToken string            `json:"bootstrapToken"`
	TimeoutSeconds int64             `json:"timeoutSeconds,omitzero"`
	Resources      backend.Resources `json:"resources,omitzero"`
	TraceParent    string            `json:"traceParent,omitempty"`
	Run            string            `json:"run"`
	Store          string            `json:"store"`
	Root           string            `json:"root,omitempty"`
	Path           string            `json:"path,omitempty"`
}

// An Endpoint is a backend.Endpoint.
type Endpoint struct {
	Address     string `json:"address"`
	AddressFile string `json:"addressFile,omitempty"`
	KeyHash     string `json:"keyHash,omitempty"`
}

// A Message is a line the helper writes: Ready first, then what the
// operation gives, or its Problem, or its Error.
type Message struct {
	Protocol int  `json:"protocol"`
	Ready    bool `json:"ready,omitzero"`
	// Problem is what is wrong, as a backend.Driver's problem; Error that
	// the helper couldn't answer, as its other errors.
	Problem *problem.Problem `json:"problem,omitzero"`
	Error   string           `json:"error,omitempty"`

	Hello     *Hello             `json:"hello,omitzero"`
	Fit       *Fit               `json:"fit,omitzero"`
	Placement *backend.Placement `json:"placement,omitzero"`
	// RunDir is, for place, the run's directory on the host, which the
	// helper chose, and the worker makes if it isn't there.
	RunDir string `json:"runDir,omitempty"`
	// Found is, for find, whether the attempt has a placement on the host.
	Found  bool    `json:"found,omitzero"`
	Status *Status `json:"status,omitzero"`
	// Scope is, for a scheduler's member's place and find, and for status,
	// the cluster the helper's scheduler reaches, as it names it.
	Scope string `json:"scope,omitempty"`
	// Statuses are, for status, what it found of each placement asked
	// about, in order.
	Statuses []JobStatus `json:"statuses,omitzero"`
	// Relay is, for relay, where it listens, once it does.
	Relay *Listening `json:"relay,omitzero"`
}

// A JobStatus is what status found of a placement, whose job's ID it
// says, as it was asked about: its Status, or, where it couldn't say, the
// Problem or the Error that says why, as a check's Message would, which
// is that placement's own, and leaves the others' be; and, as a Job says
// them, when checks first found it gone without its records, and pending
// for a reason that won't clear, for the next.
type JobStatus struct {
	ID      string           `json:"id"`
	Status  *Status          `json:"status,omitzero"`
	Problem *problem.Problem `json:"problem,omitzero"`
	Error   string           `json:"error,omitempty"`
	Ended   time.Time        `json:"ended,omitzero"`
	Stuck   time.Time        `json:"stuck,omitzero"`
}

// Hello is what the host is, and where the helper keeps what it keeps.
type Hello struct {
	// Version is the helper's Meridian version, as meridian version says.
	Version string `json:"version"`
	// OS and Arch are the host's, as Go names them.
	OS   string `json:"os"`
	Arch string `json:"arch"`
	// Host is the host's name, as it says it.
	Host string `json:"host"`
	// Home is the user's home directory on the host.
	Home string `json:"home"`
	// MachineID is the host's own ID, which, with its name, tells apart
	// the hosts that share a home, as a cluster's nodes do: Paths.State is
	// theirs.
	MachineID string `json:"machineID"`
	// Detach is how the helper starts a worker so that it outlives the
	// session it was placed from: DetachSession or DetachScope; or "",
	// where it can't now, as where the system would end the worker with
	// the session, which DetachProblem says, or where what it would do
	// isn't known for now, with no problem. The local backend's probe and
	// place decide again, and say why; a scheduler's member starts no
	// worker on the host, whose job runs it on a compute node, and needs
	// none.
	Detach        string           `json:"detach"`
	DetachProblem *problem.Problem `json:"detachProblem,omitzero"`
	// Binary is the file the helper runs, which a worker it places runs,
	// with its digest, as sha256: and hex.
	Binary Binary `json:"binary"`
	Paths  Paths  `json:"paths"`
}

// How the helper starts a worker detached from the session that placed it.
const (
	// DetachSession starts it in a session of its own (setsid), which
	// outlives the session that placed it where the system doesn't kill a
	// user's processes as their session ends.
	DetachSession = "session"
	// DetachScope starts it in a scope of the user's service manager
	// (systemd-run --user --scope), outside the session, where the system
	// kills a session's processes as it ends, and keeps the user's manager
	// running after their last session (lingering).
	DetachScope = "user-scope"
)

// A Binary is a file the helper runs, and its digest.
type Binary struct {
	Path   string `json:"path"`
	Digest string `json:"digest"`
}

// Paths are the directories the helper keeps what it keeps in on the host,
// each the user's own, which only they can use.
type Paths struct {
	// State holds the local backend's placements, which is this host's own
	// even where the home is shared: the state directory's
	// hosts/<machine ID>-<host name>.
	State string `json:"state"`
	// Cache holds workers' binaries, by their digests.
	Cache string `json:"cache"`
	// Sockets holds the sockets a coordinator listens on for the host's
	// workers, at most MaxSocketsDir bytes: the user's runtime directory's
	// meridian/, or a directory of a random name in /tmp that the helper
	// made, which no other user could make first. It is the host's own,
	// and the same from one hello to the next while it lasts.
	Sockets string `json:"sockets"`
	// Runs holds runs' directories, which the hosts that share the
	// user's home share, as a cluster's login and compute nodes do.
	Runs string `json:"runs"`
	// Batch holds a scheduler's submissions, in the home the cluster's
	// nodes share whatever the state directory is, as a scheduler's
	// Driver keeps them on the coordinator's own login node: it is made
	// as a job is placed.
	Batch string `json:"batch"`
}

// A Fit is a backend.Fit.
type Fit struct {
	Problem               *problem.Problem `json:"problem,omitzero"`
	Availability          int              `json:"availability,omitzero"`
	MaxWalltimeSeconds    int64            `json:"maxWalltimeSeconds,omitzero"`
	MarginSeconds         int64            `json:"marginSeconds,omitzero"`
	DefaultTimeoutSeconds int64            `json:"defaultTimeoutSeconds,omitzero"`
	WalltimeUnitSeconds   int64            `json:"walltimeUnitSeconds,omitzero"`
	Batch                 bool             `json:"batch,omitzero"`
}

// FitOf is f on the wire.
func FitOf(f backend.Fit) *Fit {
	return &Fit{
		Problem: f.Problem, Availability: int(f.Availability),
		MaxWalltimeSeconds: f.MaxWalltimeSeconds, MarginSeconds: f.MarginSeconds, DefaultTimeoutSeconds: f.DefaultTimeoutSeconds,
		WalltimeUnitSeconds: f.WalltimeUnitSeconds, Batch: f.Batch,
	}
}

// Fit is the backend.Fit f says.
func (f *Fit) Fit() backend.Fit {
	return backend.Fit{
		Problem: f.Problem, Availability: backend.Availability(f.Availability),
		MaxWalltimeSeconds: f.MaxWalltimeSeconds, MarginSeconds: f.MarginSeconds, DefaultTimeoutSeconds: f.DefaultTimeoutSeconds,
		WalltimeUnitSeconds: f.WalltimeUnitSeconds, Batch: f.Batch,
	}
}

// A Status is a backend.Status: State is unknown, queued, running or dead.
type Status struct {
	State   string           `json:"state"`
	End     backend.End      `json:"end,omitempty"`
	Problem *problem.Problem `json:"problem,omitzero"`
}

// The states, as Status names them.
var states = []string{backend.Unknown: "unknown", backend.Queued: "queued", backend.Running: "running", backend.Dead: "dead"}

// StatusOf is s on the wire.
func StatusOf(s backend.Status) *Status {
	state := "unknown"
	if int(s.State) >= 0 && int(s.State) < len(states) {
		state = states[s.State]
	}
	return &Status{State: state, End: s.End, Problem: s.Problem}
}

// Status is the backend.Status s says: Unknown for a state it doesn't
// know.
func (s *Status) Status() backend.Status {
	for i, name := range states {
		if name == s.State {
			return backend.Status{State: backend.State(i), End: s.End, Problem: s.Problem}
		}
	}
	return backend.Status{State: backend.Unknown}
}

// Demand is the backend.Demand d says.
func (d *Demand) Demand() backend.Demand {
	return backend.Demand{Resources: d.Resources, TimeoutSeconds: d.TimeoutSeconds, Parked: d.Parked, CallsWorkflow: d.CallsWorkflow}
}

// Request is the backend.PlaceRequest p says, but its run's directory,
// which the helper chooses.
func (p *Place) Request() backend.PlaceRequest {
	return backend.PlaceRequest{
		Attempt: p.Attempt, Name: p.Name,
		Coordinator:    backend.Endpoint{Address: p.Coordinator.Address, AddressFile: p.Coordinator.AddressFile, KeyHash: p.Coordinator.KeyHash},
		BootstrapToken: p.BootstrapToken, TimeoutSeconds: p.TimeoutSeconds, Resources: p.Resources, TraceParent: p.TraceParent,
	}
}
