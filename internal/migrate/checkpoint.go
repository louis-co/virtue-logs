package migrate

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"golang.org/x/sys/unix"
)

// A checkpoint contains counts, fingerprints and progress only. Each batch
// is marked in-flight before POST so a lost acknowledgement cannot cause an
// automatic replay of that batch, even when only a prefix was stored.
type pending struct {
	Source    Side              `json:"source"`
	Initial   Side              `json:"initial_destination"`
	Confirmed uint64            `json:"acknowledged"`
	InFlight  uint64            `json:"in_flight"`
	Recovery  *recoveryIdentity `json:"recovery,omitempty"`
}

type recoveryIdentity struct {
	Expected uint64 `json:"expected_destination_rows"`
	Digest   string `json:"expected_destination_sha256"`
	Excess   string `json:"excess_sha256"`
}

func (p *RecoveryPlan) identity() recoveryIdentity {
	return recoveryIdentity{p.Expected, p.ExpectedSHA256, p.ExcessSHA256}
}

type checkpoint struct {
	Version   int      `json:"version"`
	Job       string   `json:"job_sha256"`
	Cursor    int64    `json:"next_ns,string"`
	Completed uint64   `json:"verified_windows"`
	Chain     string   `json:"verified_chain"`
	Pending   *pending `json:"pending,omitempty"`
}

type journal struct {
	path string
	lock *os.File
	checkpoint
}

func (c Config) job() string {
	args := []any{"native-v1", c.SourceURL, c.DestinationURL, c.SourceTenant.String(), c.DestinationTenant.String(), c.Start.UnixNano(), c.End.UnixNano(), int64(c.Window)}
	if c.Reconcile {
		args = append(args, "reconcile-v1", c.RequireSourceScope)
	} else if c.RequireSourceScope {
		args = append(args, "require-source-scope-v1")
	}
	if c.AllowDeletionMarkers {
		args = append(args, "deletion-markers-v1")
	}
	b, _ := json.Marshal(args)
	d := sha256.Sum256(b)
	return hex.EncodeToString(d[:])
}

// An equal strict migration needs only the source fingerprint. A completed
// recovery must also bind the preserved destination-only occurrences.
func verifiedChain(previous string, w interval, d Diff) string {
	h := chain(previous, w, d.Source)
	if d.Source.Markers != 0 {
		h = chain(h, w, Side{Count: d.Source.Markers, Digest: d.Source.MarkerDigest})
	}
	if p := d.Recovery; p != nil {
		h = chain(h, w, Side{Count: p.Expected, Digest: p.ExpectedSHA256})
	}
	return h
}

func chain(previous string, w interval, source Side) string {
	h := sha256.New()
	_, _ = fmt.Fprintf(h, "%s/%d/%d/%d/%s", previous, w.start, w.end, source.Count, source.Digest)
	return hex.EncodeToString(h.Sum(nil))
}

func openJournal(c Config) (*journal, error) {
	return openBoundJournal(c, c.job())
}

func openBoundJournal(c Config, binding string) (*journal, error) {
	j := &journal{path: c.StatePath, checkpoint: checkpoint{Version: 1, Job: binding, Cursor: c.Start.UnixNano()}}
	if c.AllowDeletionMarkers {
		// Version 2 binds the plan before staging. Version 1 could leave
		// no evidence of a failed scan when no batch had been sent yet.
		j.Version = 2
	}
	lock, err := os.OpenFile(j.path+".lock", os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, fmt.Errorf("open checkpoint lock: %w", err)
	}
	j.lock = lock
	if err := unix.Flock(int(lock.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		j.close()
		return nil, errors.New("checkpoint is in use or locking is unsupported")
	}
	fail := func(err error) (*journal, error) { j.close(); return nil, err }
	info, err := os.Lstat(j.path)
	if errors.Is(err, os.ErrNotExist) {
		if c.Resume {
			return fail(errors.New("no checkpoint to resume"))
		}
		if err := j.save(); err != nil {
			return fail(err)
		}
		return j, nil
	}
	if err != nil {
		return fail(err)
	}
	if !c.Resume {
		return fail(errors.New("checkpoint already exists, inspect it and use -write -resume to reconcile it"))
	}
	if !info.Mode().IsRegular() || info.Size() > 64<<10 {
		return fail(errors.New("invalid checkpoint file"))
	}
	b, err := os.ReadFile(j.path)
	if err != nil {
		return fail(err)
	}
	var loaded checkpoint
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.DisallowUnknownFields()
	if dec.Decode(&loaded) != nil || dec.Decode(new(any)) != io.EOF || (loaded.Version != 1 && loaded.Version != j.Version) || loaded.Job != j.Job || loaded.Cursor < c.Start.UnixNano() || loaded.Cursor > c.End.UnixNano() || loaded.Pending != nil && loaded.Cursor == c.End.UnixNano() {
		return fail(errors.New("checkpoint is corrupt or belongs to a different migration"))
	}
	if loaded.Version < j.Version {
		if loaded.Cursor != c.End.UnixNano() && loaded.Pending == nil {
			return fail(errors.New("older deletion-marker checkpoint has no interrupted plan, verify the source and destination before using a fresh checkpoint"))
		}
		// Completed history and existing batch intents still carry the
		// required fingerprints. Keep validating them before any save.
		loaded.Version = j.Version
	}
	if p := loaded.Pending; p != nil {
		expected := p.Source.Count
		if (p.Recovery != nil) != c.Reconcile {
			return fail(errors.New("checkpoint mode mismatch"))
		}
		if r := p.Recovery; r != nil {
			if r.Expected < expected || r.Expected-expected > p.Initial.Count || len(r.Digest) != 64 || len(r.Excess) != 64 {
				return fail(errors.New("invalid checkpoint recovery plan"))
			}
			expected = r.Expected
		}
		if p.Initial.Count > expected || p.Confirmed > expected-p.Initial.Count || p.InFlight > expected-p.Initial.Count-p.Confirmed {
			return fail(errors.New("checkpoint contains inconsistent batch counts"))
		}
	}
	j.checkpoint = loaded
	return j, nil
}

func (j *journal) close() { _ = j.lock.Close() }

func (j *journal) save() error {
	dir := filepath.Dir(j.path)
	temp, err := os.CreateTemp(dir, ".ovmigrate-checkpoint-*")
	if err != nil {
		return err
	}
	defer os.Remove(temp.Name())
	enc := json.NewEncoder(temp)
	enc.SetIndent("", "  ")
	err = enc.Encode(j.checkpoint)
	if err == nil {
		err = temp.Sync()
	}
	if closeErr := temp.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		return err
	}
	if err = os.Rename(temp.Name(), j.path); err != nil {
		return err
	}
	parent, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer parent.Close()
	return parent.Sync()
}

func (j *journal) complete(w interval, d Diff) error {
	return j.advance(w, d, w.end)
}

func (j *journal) advance(w interval, d Diff, next int64) error {
	j.Chain = verifiedChain(j.Chain, w, d)
	j.Cursor = next
	j.Completed++
	j.Pending = nil
	return j.save()
}
