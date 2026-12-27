package deletion

import (
	"encoding/binary"
	"encoding/hex"
	"hash/crc32"
	"slices"
	"strings"
	"testing"
)

func TestUpgradeLegacyJournal(t *testing.T) {
	// One retired ID (2) followed by task 3 in the original OVQ1 layout.
	b, err := hex.DecodeString("4f56513100010001" + "0000000000000002" +
		"0000000000000003000000070000000b0009" + "73796e746865746963")
	ok(t, err)
	b = binary.BigEndian.AppendUint32(b, crc32.ChecksumIEEE(b))
	db := database(t, t.TempDir())
	_, err = db.WriteDeleteQueue(nil, b)
	ok(t, err)
	q := openQueue(t, db, succeed)
	active(t, q, tenant, task(3))
	if prepared, err := q.Prepared(task(3)); prepared || err != nil {
		t.Fatalf("legacy task preparation %v, %v", prepared, err)
	}
	ok(t, q.MarkPrepared(task(3)))
	q = openQueue(t, db, succeed)
	if prepared, err := q.Prepared(task(3)); !prepared || err != nil {
		t.Fatalf("upgraded task preparation %v, %v", prepared, err)
	}
	if err := q.Submit(t.Context(), task(2)); err != ErrConflict {
		t.Fatalf("lost legacy retirement: %v", err)
	}
}

func TestCancellationCapacity(t *testing.T) {
	ctx := t.Context()
	db := database(t, t.TempDir())
	var s state
	for i := range maxRecent {
		s.recent = append(s.recent, int64(2*i+2))
	}
	for i := range maxStops {
		s.stops = append(s.stops, cancellation{tenant, int64(2*i + 3)})
	}
	for i := range maxActive {
		v := task(int64(2000 + i))
		v.Filter = strings.Repeat("a", MaxFilterBytes)
		s.active = append(s.active, job{Task: v, Prepared: true})
	}
	_, err := db.WriteDeleteQueue(nil, s.encode())
	ok(t, err)
	q := openQueue(t, db, succeed)
	if !slices.Equal(q.active, s.active) {
		t.Fatal("full journal lost active jobs")
	}
	ok(t, q.Stop(ctx, tenant, 3))
	if err := q.Stop(ctx, other, 3); err != errStopsFull {
		t.Fatalf("overflowing a full cancellation list: %v", err)
	}
	if err := q.Submit(ctx, task(3)); err != ErrConflict {
		t.Fatalf("lost previous stop at capacity: %v", err)
	}
	// Stopping an admitted job advances the replay fence from 2 to 4,
	// freeing the slot for ID 3 without allowing it to replay.
	ok(t, q.Stop(ctx, tenant, 2000))
	ok(t, q.Stop(ctx, other, 5))
	ok(t, q.Submit(ctx, task(2000+maxActive)))
	q = openQueue(t, db, succeed)
	for _, v := range []Task{task(3), task(5), {ID: 5, Tenant: other, Filter: "synthetic"}} {
		if err := q.Submit(ctx, v); err != ErrConflict {
			t.Fatalf("lost cancellation for ID %d tenant %v: %v", v.ID, v.Tenant, err)
		}
	}
}

func TestReplayWindow(t *testing.T) {
	// A slow task may still be active after many newer tasks retire.
	s := state{active: []job{{Task: task(1)}}}
	for i := range maxRecent + 10 {
		s.active = append(s.active, job{Task: task(int64(i+2) * 2)})
		s = s.remove(1)
	}
	s, err := decode(s.encode(), accept)
	ok(t, err)
	if len(s.recent) != maxRecent || s.index(1) != 0 || !s.retired(4) || s.retired(51) {
		t.Fatal("incorrect replay fence after reload")
	}
	s = s.remove(0)
	if !s.retired(1) || !s.retired(44) || s.retired(51) {
		t.Fatal("late completion altered replay fence")
	}
}

func TestInvalidJournal(t *testing.T) {
	db := database(t, t.TempDir())
	valid := state{active: []job{{Task: task(3)}}, recent: []int64{1, 2}}.encode()
	badChecksum := slices.Clone(valid)
	badChecksum[len(valid)-1] ^= 1
	reseal := func(b []byte) []byte {
		return binary.BigEndian.AppendUint32(slices.Clone(b), crc32.ChecksumIEEE(b))
	}
	future := slices.Clone(valid)
	future[3] = '3'
	unusedFlag := slices.Clone(valid)
	unusedFlag[11] = 2
	bad := [][]byte{badChecksum, reseal(future[:len(future)-4]), reseal(unusedFlag[:len(unusedFlag)-4]), reseal(valid), valid[:len(valid)-1]}
	for i := 8; i < len(valid)-4; i++ {
		bad = append(bad, reseal(valid[:i]))
	}
	for _, s := range []state{
		{recent: []int64{0}},
		{recent: []int64{2, 1}},
		{recent: []int64{1, 1}},
		{recent: make([]int64, maxRecent+1)},
		{active: make([]job, maxActive+1)},
		{active: []job{{Task: task(0)}}},
		{active: []job{{Task: task(1)}, {Task: task(1)}}},
		{active: []job{{Task: task(1)}}, recent: []int64{1}},
		{stops: []cancellation{{tenant, 0}}},
		{stops: []cancellation{{tenant, 1}, {tenant, 1}}},
		{stops: []cancellation{{tenant, 1}}, recent: []int64{1}},
		{stops: []cancellation{{tenant, 1}}, active: []job{{Task: task(1)}}},
		{stops: make([]cancellation, maxStops+1)},
	} {
		bad = append(bad, s.encode())
	}
	var prev []byte
	for i, b := range bad {
		_, err := db.WriteDeleteQueue(prev, b)
		ok(t, err)
		if _, err := Open(db, accept, succeed); err != errJournal {
			t.Fatalf("case %d: %v", i, err)
		}
		prev = b
	}
}
