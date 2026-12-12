package hostproto

import (
	jsonv2 "encoding/json/v2"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/parallelworks/meridian/backend"
	"github.com/parallelworks/meridian/problems"
)

// The wire's names are the protocol: a ready line, and a request whose
// members are empty, keep the members they have.
func TestWire(t *testing.T) {
	for _, tc := range []struct {
		v    any
		want string
	}{
		{Message{Protocol: Version, Ready: true}, `{"protocol":2,"ready":true}`},
		{Request{Member: &backend.Member{Name: "m", Backend: "ssh"}, Demand: &Demand{}}, `{"member":{"name":"m","backend":"ssh"},"demand":{}}`},
		{Request{Member: &backend.Member{Name: "m", Backend: "ssh"}, Demand: &Demand{Parked: []string{"a1"}}}, `{"member":{"name":"m","backend":"ssh"},"demand":{"parked":["a1"]}}`},
		{Message{Protocol: Version, Status: StatusOf(backend.Status{State: backend.Dead, End: backend.EndWithdrawn})}, `{"protocol":2,"status":{"state":"dead","end":"withdrawn"}}`},
		{Message{Protocol: Version, Error: "busy"}, `{"protocol":2,"error":"busy"}`},
		{
			Request{Member: &backend.Member{Name: "m", Backend: "slurm"}, Scope: "c1", Placements: []Job{{Attempt: "a1", ID: "7"}, {Attempt: "a2", ID: "8", Ended: time.Unix(1_800_000_000, 0).UTC()}}},
			`{"member":{"name":"m","backend":"slurm"},"scope":"c1","placements":[{"attempt":"a1","id":"7"},{"attempt":"a2","id":"8","ended":"2027-01-15T08:00:00Z"}]}`,
		},
		{
			Request{Member: &backend.Member{Name: "m", Backend: "slurm"}, Relay: &Relay{Socket: "/run/user/1/meridian/0a.sock", Key: "batch-0a"}},
			`{"member":{"name":"m","backend":"slurm"},"relay":{"socket":"/run/user/1/meridian/0a.sock","key":"batch-0a"}}`,
		},
		{Message{Protocol: Version, Relay: &Listening{Addresses: []string{"10.1.0.5:40211"}}}, `{"protocol":2,"relay":{"addresses":["10.1.0.5:40211"]}}`},
		{Endpoint{AddressFile: "/home/u/.local/state/meridian/batch/relays/batch-0a.json", KeyHash: "sha256:00"}, `{"address":"","addressFile":"/home/u/.local/state/meridian/batch/relays/batch-0a.json","keyHash":"sha256:00"}`},
		{
			Message{Protocol: Version, Scope: "c1", Statuses: []JobStatus{{ID: "7", Status: StatusOf(backend.Status{State: backend.Queued})}, {ID: "8", Error: "busy"}}},
			`{"protocol":2,"scope":"c1","statuses":[{"id":"7","status":{"state":"queued"}},{"id":"8","error":"busy"}]}`,
		},
	} {
		data, err := jsonv2.Marshal(tc.v, jsonv2.Deterministic(true))
		if err != nil || string(data) != tc.want {
			t.Errorf("%+v is %s, %v; want %s", tc.v, data, err, tc.want)
		}
	}
}

// What a Driver gives goes over the wire and back as it was.
func TestRoundTrip(t *testing.T) {
	for _, s := range []backend.Status{{State: backend.Unknown}, {State: backend.Queued}, {State: backend.Running}, {State: backend.Dead, End: backend.EndExited}} {
		if got := StatusOf(s).Status(); got != s {
			t.Errorf("%+v came back %+v", s, got)
		}
	}
	fit := backend.Fit{
		Problem:      problems.ResourcesExceedMember.Problem(problems.Params{"member": "m", "resource": "cpu", "asks": int64(2), "offers": int64(1)}),
		Availability: backend.HasCapacity, MaxWalltimeSeconds: 3600, MarginSeconds: 60, DefaultTimeoutSeconds: 600, Batch: true,
	}
	data, err := jsonv2.Marshal(FitOf(fit))
	if err != nil {
		t.Fatal(err)
	}
	var wire Fit
	if err := jsonv2.Unmarshal(data, &wire); err != nil {
		t.Fatal(err)
	}
	got := wire.Fit()
	if got.Problem == nil || got.Problem.Code != fit.Problem.Code || got.Availability != fit.Availability ||
		got.MaxWalltimeSeconds != fit.MaxWalltimeSeconds || got.MarginSeconds != fit.MarginSeconds || got.DefaultTimeoutSeconds != fit.DefaultTimeoutSeconds || got.Batch != fit.Batch {
		t.Errorf("%+v came back %+v", fit, got)
	}
	p := Place{Attempt: "a", Name: "n", Coordinator: Endpoint{Address: "/s", KeyHash: "sha256:00"}, BootstrapToken: "t", TimeoutSeconds: 5, Resources: backend.Resources{GPU: 1}, TraceParent: "tp", Run: "1", Store: "s"}
	req := p.Request()
	if req.Attempt != "a" || req.Name != "n" || req.Coordinator != (backend.Endpoint{Address: "/s", KeyHash: "sha256:00"}) || req.BootstrapToken != "t" ||
		req.TimeoutSeconds != 5 || req.Resources.GPU != 1 || req.TraceParent != "tp" || req.RunDir != "" {
		t.Errorf("the place request is %+v", req)
	}
	if req := (&Place{Coordinator: Endpoint{AddressFile: "/f.json", KeyHash: "sha256:00"}}).Request(); req.Coordinator != (backend.Endpoint{AddressFile: "/f.json", KeyHash: "sha256:00"}) {
		t.Errorf("the place request of an address file is %+v", req)
	}
	if d := (&Demand{Resources: backend.Resources{Memory: 1}, TimeoutSeconds: 2, Parked: []string{"a1"}}).Demand(); d.Resources.Memory != 1 || d.TimeoutSeconds != 2 || !slices.Equal(d.Parked, []string{"a1"}) {
		t.Errorf("the demand is %+v", d)
	}
}

// TestStatusRoundTrip checks that a status goes over the wire and back
// as it was: its placements, each with what it says, a dead job's problem
// among it, of which one that couldn't be checked has its own problem or
// error, and the times its checks first found it gone or stuck.
func TestStatusRoundTrip(t *testing.T) {
	vanished := problems.SchedulerJobVanished.Problem(problems.Params{"id": "7"})
	elsewhere := problems.SchedulerPlacementElsewhere.Problem(problems.Params{"host": "login1"})
	ended := time.Unix(1_800_000_000, 0)
	m := Message{Protocol: Version, Scope: "c1", Statuses: []JobStatus{
		{Status: StatusOf(backend.Status{State: backend.Dead, Problem: vanished})},
		{Status: StatusOf(backend.Status{State: backend.Unknown}), Problem: elsewhere},
		{Status: StatusOf(backend.Status{State: backend.Unknown}), Error: "busy", Ended: ended, Stuck: ended.Add(time.Second)},
	}}
	data, err := jsonv2.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	var back Message
	if err := jsonv2.Unmarshal(data, &back, jsonv2.RejectUnknownMembers(true)); err != nil {
		t.Fatal(err)
	}
	if len(back.Statuses) != 3 || back.Scope != "c1" {
		t.Fatalf("%s came back %+v", data, back)
	}
	if got := back.Statuses[0].Status.Status(); got.State != backend.Dead || got.Problem == nil || got.Problem.Code != vanished.Code || got.Problem.Params["id"] != "7" {
		t.Errorf("a dead job's problem came back %+v", got)
	}
	if got := back.Statuses[1]; got.Problem == nil || got.Problem.Code != elsewhere.Code || got.Status.Status().State != backend.Unknown {
		t.Errorf("a placement's own problem came back %+v", got)
	}
	if got := back.Statuses[2]; got.Error != "busy" || !got.Ended.Equal(ended) || !got.Stuck.Equal(ended.Add(time.Second)) {
		t.Errorf("a placement's error came back %+v", got)
	}
	req := Request{Member: &backend.Member{Name: "m", Backend: "slurm"}, Scope: "c1", Placements: []Job{{Attempt: "a1", ID: "7", Ended: ended, Stuck: ended}}}
	if data, err = jsonv2.Marshal(req); err != nil {
		t.Fatal(err)
	}
	var backReq Request
	err = jsonv2.Unmarshal(data, &backReq, jsonv2.RejectUnknownMembers(true))
	if same := len(backReq.Placements) == 1 && backReq.Placements[0].Attempt == "a1" && backReq.Placements[0].ID == "7" &&
		backReq.Placements[0].Ended.Equal(ended) && backReq.Placements[0].Stuck.Equal(ended); err != nil || !same || backReq.Scope != "c1" {
		t.Errorf("%+v came back %+v, %v", req, backReq, err)
	}
	if got := (&Status{State: "lost"}).Status(); got.State != backend.Unknown {
		t.Errorf("a state the protocol doesn't have is %+v", got)
	}
}

// TestDemandCrosses checks that every field of a backend.Demand but Tries,
// which the coordinator counts, crosses to meridian host and back: one
// added to backend.Demand fails here until it does, or says why not.
func TestDemandCrosses(t *testing.T) {
	var d backend.Demand
	v := reflect.ValueOf(&d).Elem()
	for i := range v.NumField() {
		f := v.Field(i)
		switch name := v.Type().Field(i).Name; f.Kind() {
		case reflect.Struct:
			f.Field(0).SetInt(1)
		case reflect.Int, reflect.Int64:
			if name != "Tries" {
				f.SetInt(7)
			}
		case reflect.Slice:
			f.Set(reflect.ValueOf([]string{"a1"}))
		case reflect.Bool:
			f.SetBool(true)
		default:
			t.Fatalf("backend.Demand.%s is of a kind the test doesn't set: %s", name, f.Kind())
		}
	}
	data, err := jsonv2.Marshal(DemandOf(d))
	if err != nil {
		t.Fatal(err)
	}
	var back Demand
	if err := jsonv2.Unmarshal(data, &back, jsonv2.RejectUnknownMembers(true)); err != nil {
		t.Fatal(err)
	}
	if got := back.Demand(); !reflect.DeepEqual(got, d) {
		t.Errorf("%+v came back %+v", d, got)
	}
}
