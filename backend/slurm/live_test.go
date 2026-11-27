package slurm

import (
	"slices"
	"strings"
	"testing"

	"github.com/parallelworks/meridian/internal/slurmtest"
)

// The TestLive tests run Slurm's own commands, of make test-slurm's
// cluster (internal/slurmtest), and check what the backend reads of what
// they print.

// TestLiveInfo checks what Info reads of scontrol show config: the
// release, 23.11, the cluster's name, its controller, and whether it keeps
// accounting, as make test-slurm set it up.
func TestLiveInfo(t *testing.T) {
	slurmtest.Required(t)
	info, err := (&Scheduler{}).Info(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(info.Version, "23.11.") || info.Cluster != slurmtest.Cluster || !slices.Equal(info.Controllers, []string{slurmtest.Node}) {
		t.Errorf("Info is %+v", info)
	}
	if info.Accounting != slurmtest.Accounting() {
		t.Errorf("Info says accounting is %v, want %v", info.Accounting, slurmtest.Accounting())
	}
	if info.FirstPort != 0 || info.LastPort != 0 {
		t.Errorf("Info says the ports are %d-%d, of a cluster without SrunPortRange", info.FirstPort, info.LastPort)
	}
}
