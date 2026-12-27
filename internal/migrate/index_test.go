package migrate

import (
	"crypto/sha256"
	"errors"
	"math/rand/v2"
	"os"
	"reflect"
	"testing"
)

func TestExternalIndexEquivalent(t *testing.T) {
	rnd := rand.New(rand.NewPCG(111, 91))
	type occurrence struct {
		key    digest
		source bool
	}
	var rows []occurrence
	truth := make(map[digest]pair)
	for range 1900 {
		k := digest(sha256.Sum256([]byte{byte(rnd.IntN(225))}))
		source := rnd.IntN(10) < 6
		rows = append(rows, occurrence{k, source})
		p := truth[k]
		if source {
			p.source++
		} else {
			p.target++
		}
		truth[k] = p
	}
	var expected Diff
	for _, limit := range []int{1000, 11, 67, 199} {
		dir := t.TempDir()
		v := newInventory(limit, dir)
		rnd.Shuffle(len(rows), func(i, j int) { rows[i], rows[j] = rows[j], rows[i] })
		for _, r := range rows {
			if err := v.add(t.Context(), r.key, r.source); err != nil {
				t.Fatal(err)
			}
		}
		if err := v.finish(t.Context()); err != nil {
			t.Fatal(err)
		}
		actual, err := v.inspect(t.Context(), 100)
		if err != nil {
			t.Fatal(err)
		}
		if actual.Spilled != (limit < len(truth)) {
			t.Error("unexpected spill status")
		}
		actual.Spilled = false
		if limit == 1000 {
			expected = actual
		} else if !reflect.DeepEqual(actual, expected) {
			t.Fatal("aggregate or samples changed with input order or disk spill")
		}
		for key, p := range truth {
			for i := uint64(0); i < p.source; i++ {
				send, err := v.consume(key)
				if err != nil || send != (i >= p.target) {
					t.Fatal("incorrect missing-row decision", send, err)
				}
			}
			if _, err := v.consume(key); !errors.Is(err, errChanged) {
				t.Fatal("allowed extra occurrence")
			}
		}
		if _, err := v.consume(digest{}); !errors.Is(err, errChanged) {
			t.Fatal("allowed unobserved digest")
		}
		files, err := os.ReadDir(dir)
		if err != nil || len(files) != 0 {
			t.Fatal("spill files retained names")
		}
		v.close()
	}
}

func TestRecordIdentity(t *testing.T) {
	c := testConfig(t)
	w := interval{c.Start.UnixNano(), c.End.UnixNano()}
	a := `{"_time":"` + c.Start.Format("2006-01-02T15:04:05.999999999Z07:00") + `","_stream_id":"source","_stream":"{zone=\"x\",app=\"api\"}","app":"api","app":"worker","zone":"x","_msg":"hello"}`
	b := `{"_msg":"hello","app":"worker","_stream":"{app=\"api\",zone=\"x\"}","_stream_id":"destination","zone":"x","_time":"` + c.Start.Format("2006-01-02T15:04:05.999999999Z07:00") + `"}`
	x, err := readRecord([]byte(a), w, c.SourceTenant)
	if err != nil {
		t.Fatal(err)
	}
	y, err := readRecord([]byte(b), w, c.DestinationTenant)
	if err != nil || x.key != y.key || !x.shadow || !y.shadow {
		t.Fatal("wire order, tenant or opaque ID changed row identity")
	}
	if string(x.payload[:8]) == string(y.payload[:8]) {
		t.Fatal("tenant prefix did not change")
	}
}
