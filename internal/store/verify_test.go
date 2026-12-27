package store

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"slices"
	"testing"

	"github.com/louis-co/open-vlogs/internal/logdata"
)

func TestVerifyPart(t *testing.T) {
	writer, err := createPart(t.TempDir())
	requireOK(t, err)
	defer writer.abort()
	const n = 5000
	for _, id := range []logdata.Tenant{tenantA, tenantB} {
		rows := make([]logdata.Row, n)
		for i := range rows {
			rows[i] = testRow(id, testTime.UnixNano()+int64(i/2), fmt.Sprintf("synthetic row %d", i))
		}
		requireOK(t, writer.append(id, rows))
	}
	p, err := writer.finish()
	requireOK(t, err)
	data, err := os.ReadFile(p.path)
	requireOK(t, err)
	total, err := VerifyPart(t.Context(), bytes.NewReader(data), p.size, "20261225")
	if err != nil || total != 2*n {
		t.Fatal(total, err)
	}
	counts := make(map[logdata.Tenant]int64)
	total, err = VerifyPartTenants(t.Context(), bytes.NewReader(data), p.size, "20261225", func(id logdata.Tenant, rows int64) {
		counts[id] += rows
	})
	if err != nil || total != 2*n || len(counts) != 2 || counts[tenantA] != n || counts[tenantB] != n {
		t.Fatal(total, counts, err)
	}
	for _, pos := range []int{0, len(data) / 2, len(data) - 1, len(data) - footerSize - 1} {
		bad := slices.Clone(data)
		bad[pos] ^= 1
		if _, err := VerifyPartTenants(t.Context(), bytes.NewReader(bad), int64(len(bad)), "20261225", func(logdata.Tenant, int64) {
			t.Fatal("reported a tenant from a corrupt part")
		}); err == nil {
			t.Fatal("accepted corruption", pos)
		}
	}
	if _, err := VerifyPart(t.Context(), bytes.NewReader(data), p.size, "20261226"); err == nil {
		t.Fatal("accepted wrong day")
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := VerifyPart(ctx, bytes.NewReader(data), p.size, "20261225"); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}
