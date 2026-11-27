package batch_test

import (
	"context"
	"crypto/rand"
	"encoding/json/jsontext"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/parallelworks/meridian/backend"
	"github.com/parallelworks/meridian/backend/batch"
	"github.com/parallelworks/meridian/backend/slurm"
	"github.com/parallelworks/meridian/internal/kindtest"
	"github.com/parallelworks/meridian/internal/slurmtest"
	"github.com/parallelworks/meridian/problems"
)

// TestLiveCannotStart checks the driver with make test-slurm's cluster
// (internal/slurmtest): a job on the short partition, whose walltime is
// longer than the partition allows, which the cluster queues all the
// same (EnforcePartLimits=NO), pends for PartitionTimeLimit, which never
// clears; Check withdraws it once it has pended so for timing.stuck, here
// a few seconds, cancels it, removes its token, and says it is dead with
// scheduler_job_cannot_start, as a check after its cancel does too. The
// job never runs, so its binary is a path with nothing there.
func TestLiveCannotStart(t *testing.T) {
	slurmtest.Required(t)
	key := make([]byte, batch.MinKeyLen)
	_, _ = rand.Read(key)
	d := &batch.Driver{
		Scheduler: &slurm.Scheduler{}, Dir: filepath.Join(t.TempDir(), "batch"), Key: key,
		Binary: func() (string, string, error) { return "/nonexistent/meridian", "sha256:00", nil },
	}
	batch.SetStuck(d, 5*time.Second)
	m := &backend.Member{Name: "m", Backend: "slurm", Settings: jsontext.Value(`{"partition":"short"}`)}
	// Ten minutes and the margin, where short allows one.
	p, err := d.Place(t.Context(), m, backend.PlaceRequest{
		Attempt: "a1", BootstrapToken: "the-token", TimeoutSeconds: 600, Coordinator: backend.Endpoint{Address: "/run/c.sock"},
	})
	if err != nil {
		t.Fatal(err)
	}
	_, id, _ := strings.Cut(p.ID, "/")
	t.Cleanup(func() { _ = (&slurm.Scheduler{}).Cancel(context.WithoutCancel(t.Context()), id) })
	sub := filepath.Join(d.Dir, "a1", "1")
	if limit := slurmtest.Scontrol(t, "--oneliner", "show", "job", id); !strings.Contains(limit, "TimeLimit=00:15:00") || !strings.Contains(limit, "Partition=short") {
		t.Errorf("the job is %s", limit)
	}
	deadline := time.Now().Add(2 * time.Minute)
	for {
		if _, reason := slurmtest.State(t, id); reason == "PartitionTimeLimit" {
			break
		}
		if time.Now().After(deadline) {
			state, reason := slurmtest.State(t, id)
			t.Fatalf("job %s is %s (%s) two minutes on, not pending for PartitionTimeLimit", id, state, reason)
		}
		time.Sleep(time.Second) //nolint:forbidigo // Slurm's state, which nothing signals
	}
	// The first check that finds it stuck leaves it queued.
	batch.Refresh(d)
	if st, err := d.Check(t.Context(), m, p); err != nil || st.State != backend.Queued {
		t.Fatalf("the first check of a job pending for PartitionTimeLimit: %+v, %v", st, err)
	}
	if state, _ := slurmtest.State(t, id); state != "PENDING" {
		t.Errorf("job %s is %s after the first check", id, state)
	}
	var st backend.Status
	for deadline := time.Now().Add(time.Minute); ; {
		batch.Refresh(d)
		if st, err = d.Check(t.Context(), m, p); err != nil {
			t.Fatal(err)
		}
		if st.State != backend.Queued {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the job is still queued a minute after it was first found stuck")
		}
		time.Sleep(time.Second) //nolint:forbidigo // the driver's stuck time, which nothing signals
	}
	for i := range 2 {
		if st.State != backend.Dead {
			t.Fatalf("check %d: %+v", i, st)
		}
		if got := kindtest.Want(t, st.Problem, problems.SchedulerJobCannotStart); got.Params["id"] != id || got.Params["reason"] != "PartitionTimeLimit" {
			t.Errorf("check %d's params are %v", i, got.Params)
		}
		if i == 0 {
			slurmtest.WaitState(t, id, time.Minute, "CANCELLED")
			batch.Refresh(d)
			if st, err = d.Check(t.Context(), m, p); err != nil {
				t.Fatal(err)
			}
		}
	}
	if _, err := os.Lstat(filepath.Join(sub, batch.TokenFile)); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("the token's file: %v", err)
	}
}
