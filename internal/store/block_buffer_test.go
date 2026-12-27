package store

import (
	"bytes"
	"io"
	"reflect"
	"testing"
)

// Hiding AvailableBuffer exercises ordinary io.Writer, including the
// unprofitable compression path where only the original bytes can survive.
type plainBlockOutput struct{ io.Writer }

func TestColumnEncodingReusesOnlyUnusedOutput(t *testing.T) {
	rows := makeDenseDataset(785, 3073, 5, 10)
	batchSet := []batch{{tenant: tenantA, packed: packTestRows(rows)}}
	order := orderRows(batchSet)
	var reference bytes.Buffer
	want, err := encodeBlock(plainBlockOutput{&reference}, tenantA, batchSet, order)
	if err != nil {
		t.Fatal(err)
	}
	payload := reference.Bytes()
	prefix := bytes.Repeat([]byte{0xbf}, 123)
	for _, remaining := range []int{0, 1, 2, 16, 127, 4096, len(payload) - 1, len(payload), 2 * len(payload)} {
		storage := bytes.Repeat([]byte{0xfb}, len(prefix)+remaining)
		copy(storage, prefix)
		buf := bytes.NewBuffer(storage[:len(prefix)])
		b, err := encodeBlock(buf, tenantA, batchSet, order)
		if err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(b, want) || !bytes.Equal(buf.Bytes()[:len(prefix)], prefix) || !bytes.Equal(buf.Bytes()[len(prefix):], payload) {
			t.Fatalf("changed output at %d bytes of free capacity", remaining)
		}
		// All returned metadata must outlive reuse by an unrelated writer.
		clear(buf.Bytes())
		if !reflect.DeepEqual(b, want) {
			t.Fatal("index aliases output buffer")
		}
	}
}

func BenchmarkPartBufferReuse(b *testing.B) {
	for _, ds := range []struct {
		name             string
		constant, varied int
	}{
		{"dense", 8, 16}, {"varied", 0, 32},
	} {
		b.Run(ds.name, func(b *testing.B) {
			rows := makeDenseDataset(635, maxBlockRows, ds.constant, ds.varied)
			input := []batch{{tenant: tenantA, packed: packTestRows(rows)}}
			w := &partWriter{buffer: new(bytes.Buffer)}
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				if err := w.appendBatches(tenantA, input); err != nil {
					b.Fatal(err)
				}
				w.pos = 0
				w.buffer.Reset()
				w.blocks = w.blocks[:0]
			}
		})
	}
}
