package batch

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"sync"

	"github.com/parallelworks/meridian/backend"
	"github.com/parallelworks/meridian/problems"
)

// IDs name a scheduler's jobs in placements' IDs, job:<scope tag>/<id>,
// with a key the coordinator keeps: the layer over the jobs by their own
// IDs (Ref), which both a Driver of this machine's login node and a Remote
// of another's are, so that a placement's ID says which cluster its job is
// on without naming it, and the key never leaves the coordinator. A login
// node driven from afar says its jobs' IDs, and its cluster's name, in the
// clear, to the coordinator alone.
type IDs struct {
	// Scheduler is the scheduler's name, slurm, and Key the key of the
	// hash that tags a cluster: at least MinKeyLen bytes, the same for
	// every replica, and kept, as the placements it names clusters in are.
	Scheduler string
	Key       []byte

	mu sync.Mutex
	// tags are the clusters' tags, by the cluster's name.
	tags map[string]string
}

// keyedHash returns the keyed hash of what, by key, which names it without
// saying it: the hex of the first 128 bits of its HMAC-SHA256.
func keyedHash(key []byte, what string) (string, error) {
	if len(key) < MinKeyLen {
		return "", fmt.Errorf("batch: the driver's key has %d bytes, fewer than %d", len(key), MinKeyLen)
	}
	mac := hmac.New(sha256.New, key)
	mac.Write([]byte(what))
	return hex.EncodeToString(mac.Sum(nil)[:16]), nil
}

// Tag returns the keyed hash that names the cluster scope, as its
// scheduler's Info names it, in a placement's ID. It is computed once for
// each cluster.
func (n *IDs) Tag(scope string) (string, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if t, ok := n.tags[scope]; ok {
		return t, nil
	}
	t, err := keyedHash(n.Key, "cluster\x00"+n.Scheduler+"\x00"+scope)
	if err != nil {
		return "", err
	}
	if n.tags == nil {
		n.tags = map[string]string{}
	}
	n.tags[scope] = t
	return t, nil
}

// Check says whether the IDs can name anything: not with a key shorter
// than MinKeyLen.
func (n *IDs) Check() error {
	_, err := keyedHash(n.Key, "")
	return err
}

// Of returns the ID of the placement of the job id on the cluster scope:
// an error for an ID no scheduler gives, or no cluster, as a login node's
// answer could hold, whose placement could never be checked or cancelled.
func (n *IDs) Of(scope, id string) (string, error) {
	if !ValidJob(id) || scope == "" {
		return "", fmt.Errorf("batch: %q on the cluster %q is no job a placement can name", id, scope)
	}
	tag, err := n.Tag(scope)
	if err != nil {
		return "", err
	}
	return placementID(tag, id), nil
}

// Placement returns p, a job's placement whose ID is the scheduler's own,
// on the cluster scope, with its ID as a placement's.
func (n *IDs) Placement(scope string, p backend.Placement) (backend.Placement, error) {
	id, err := n.Of(scope, p.ID)
	p.ID = id
	return p, err
}

// Job returns the scheduler's ID of the job of p, a placement on the
// cluster scope, which the scheduler's commands on host reach now. A
// placement whose job is on another cluster is
// problems.SchedulerPlacementElsewhere: a cause that won't pass by itself,
// which the coordinator gives a while, and then loses the attempt with.
func (n *IDs) Job(p backend.Placement, scope, host string) (string, error) {
	tag, id, ok := parseID(p.ID)
	if !ok {
		return "", fmt.Errorf("batch: %q isn't the ID of a batch job's placement", p.ID)
	}
	ours, err := n.Tag(scope)
	if err != nil {
		return "", err
	}
	if tag != ours {
		return "", problems.SchedulerPlacementElsewhere.Problem(problems.Params{"host": host})
	}
	return id, nil
}
