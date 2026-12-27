package backup

import (
	"archive/tar"
	"bytes"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"hash/crc32"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/klauspost/compress/zstd"
	"github.com/louis-co/open-vlogs/internal/logdata"
	"github.com/louis-co/open-vlogs/internal/store"
)

func TestVerifiedTenantInventory(t *testing.T) {
	base := t.TempDir()
	db, err := store.Open(filepath.Join(base, "source"), store.Options{Now: func() time.Time { return now }, DisableBackground: true})
	check(t, err)
	write := func(age int, account, project uint32, duplicates int) {
		t.Helper()
		row := logdata.Row{Time: now.AddDate(0, 0, -age).UnixNano(), Fields: map[string]string{
			"_msg": "private event", "_stream": "{}", "private_field": "private value", "tenant": "88:99",
		}}
		id := logdata.Tenant{Account: account, Project: project}
		check(t, db.Write(t.Context(), id, slices.Repeat([]logdata.Row{row}, duplicates)))
		check(t, db.Flush())
	}
	write(1, 10, 2, 1)
	write(1, 2, 10, 2)
	write(1, 2, 2, 3)
	write(1, 2, 10, 2)
	write(0, math.MaxUint32, math.MaxUint32, 1)
	write(0, 0, 0, 2)
	write(0, 2, 10, 1)
	paths, err := db.Snapshot("")
	check(t, err)
	check(t, db.Close())
	o := Options{Archive: filepath.Join(base, "archive.tar")}
	created, err := Create(t.Context(), CreateOptions{Options: o, Snapshots: paths})
	check(t, err)
	listed, err := List(t.Context(), o)
	check(t, err)
	for _, r := range []Report{created, listed} {
		data, err := json.Marshal(r)
		check(t, err)
		if bytes.Contains(data, []byte(`"tenants"`)) {
			t.Fatal("unexpected tenant metadata", string(data))
		}
	}

	older := []TenantSummary{{"2:2", 3}, {"2:10", 4}, {"10:2", 1}}
	newer := []TenantSummary{{"0:0", 2}, {"2:10", 1}, {"4294967295:4294967295", 1}}
	both := []TenantSummary{{"0:0", 2}, {"2:2", 3}, {"2:10", 5}, {"10:2", 1}, {"4294967295:4294967295", 1}}
	o.ExpectedSHA256 = created.SHA256
	for _, tc := range []struct {
		prefix string
		total  []TenantSummary
		days   [][]TenantSummary
	}{
		{"", both, [][]TenantSummary{older, newer}},
		{"20260511", older, [][]TenantSummary{older}},
		{"20260512", newer, [][]TenantSummary{newer}},
	} {
		o.Prefix = tc.prefix
		assertReport := func(r Report, err error) {
			t.Helper()
			check(t, err)
			if !r.Verified || r.SHA256 != created.SHA256 || !slices.Equal(r.Tenants, tc.total) || len(r.Partitions) != len(tc.days) {
				t.Fatal(tc.prefix, r)
			}
			var total int64
			for i, p := range r.Partitions {
				var rows int64
				for _, tenant := range p.Tenants {
					rows += tenant.Rows
				}
				if rows != p.Rows || !slices.Equal(p.Tenants, tc.days[i]) {
					t.Fatal(p)
				}
				total += rows
			}
			if total != r.Rows {
				t.Fatal(r)
			}
			data, err := json.Marshal(r)
			check(t, err)
			if bytes.Contains(data, []byte("private")) || bytes.Contains(data, []byte("88:99")) {
				t.Fatal("leaked fields or used a tenant field instead of the block tenant")
			}
		}
		assertReport(Verify(t.Context(), o))
		dest := filepath.Join(t.TempDir(), "recovered")
		o.DryRun = true
		assertReport(Restore(t.Context(), o, dest))
		o.DryRun = false
		if !linkArchives {
			assertReport(Restore(t.Context(), o, dest))
			guard, err := os.Stat(filepath.Join(dest, store.RestoreMarker))
			check(t, err)
			if guard.Size() != 0 {
				t.Fatal("invalid restore guard")
			}
		}
	}
	o.ExpectedSHA256 = strings.Repeat("0", 64)
	if r, err := Verify(t.Context(), o); err == nil || r.Verified || r.Tenants != nil || r.Partitions[0].Tenants != nil {
		t.Fatal("published counts before digest check", r, err)
	}
}

func TestTenantInventoryLimit(t *testing.T) {
	var inv tenantInventory
	add := inv.nextDay()
	for n := range maxTenantDays - 1 {
		add(logdata.Tenant{Account: uint32(n)}, 1)
	}
	add = inv.nextDay()
	add(logdata.Tenant{}, 1)
	add(logdata.Tenant{}, 5)
	if inv.overflow || inv.days[1][logdata.Tenant{}] != 6 {
		t.Fatal("repeated tenant consumed a new slot")
	}
	add(logdata.Tenant{Project: 1}, 1)
	add(logdata.Tenant{}, 1)
	if !inv.overflow || inv.days != nil || inv.nextDay() != nil {
		t.Fatal("kept tracking tenants beyond the selection limit")
	}
	r := Report{Rows: maxTenantDays + 7, Verified: true, Partitions: []Summary{{}, {}}}
	inv.report(&r)
	data, err := json.Marshal(r)
	check(t, err)
	if !r.Verified || r.Rows != maxTenantDays+7 || bytes.Contains(data, []byte(`"tenants"`)) || len(r.Warnings) != 1 || !strings.Contains(r.Warnings[0], "omitted") {
		t.Fatal(r)
	}
}

// Assemble a v1 archive independently of Create and the current manifest
// types. The old OVL1 part has a JSON block index and one zero time delta.
func TestTenantInventoryLegacyArchive(t *testing.T) {
	table := crc32.MakeTable(crc32.Castagnoli)
	raw := []byte(fmt.Sprintf(`[{"Tenant":{"account_id":12,"project_id":30},"First":%d,"Last":%d,"Rows":1,"Columns":[{"n":"_msg","v":"old"},{"n":"_stream","v":"{}"},{"n":"_time","p":1,"r":1,"c":%d}]}]`, now.UnixNano(), now.UnixNano(), crc32.Checksum([]byte{0}, table)))
	encoder, err := zstd.NewWriter(nil)
	check(t, err)
	defer encoder.Close()
	packed := encoder.EncodeAll(raw, nil)
	part := append([]byte{0}, packed...)
	part = binary.LittleEndian.AppendUint32(part, uint32(len(packed)))
	part = binary.LittleEndian.AppendUint32(part, uint32(len(raw)))
	part = binary.LittleEndian.AppendUint32(part, crc32.Checksum(packed, table))
	part = append(part, "OVL1"...)
	empty := []byte(`{"Format":1,"Sealed":0,"Parts":[]}`)
	day := []byte(`{"Format":1,"Sealed":1,"Parts":["part-1.ovl"]}`)
	entryJSON := func(name string, data []byte) string {
		return fmt.Sprintf(`{"name":"%s","size":%d,"sha256":"%s"}`, name, len(data), sumBytes(data))
	}
	meta := []byte(`{"format":"open-vlogs-snapshot","version":1,"created":"2026-05-13T00:00:00Z","partitions":[` +
		`{"day":"20260511","snapshot":"20260513000000-1","rows":0,"files":[` + entryJSON("manifest.json", empty) + `]},` +
		`{"day":"20260512","snapshot":"20260513000000-2","rows":1,"files":[` + entryJSON("manifest.json", day) + "," + entryJSON("part-1.ovl", part) + `]}]}`)
	var buf bytes.Buffer
	w := tar.NewWriter(&buf)
	write := func(name string, data []byte) {
		check(t, w.WriteHeader(header(name, int64(len(data)))))
		_, err := w.Write(data)
		check(t, err)
	}
	write("OPEN-VLOGS.json", meta)
	write("OPEN-VLOGS.sha256", checksum(meta))
	write("partitions/20260511/manifest.json", empty)
	write("partitions/20260512/manifest.json", day)
	write("partitions/20260512/part-1.ovl", part)
	check(t, w.Close())
	o := Options{Archive: filepath.Join(t.TempDir(), "old.tar"), ExpectedSHA256: sumBytes(buf.Bytes())}
	check(t, os.WriteFile(o.Archive, buf.Bytes(), 0600))
	r, err := Verify(t.Context(), o)
	check(t, err)
	if r.Version != 1 || !slices.Equal(r.Tenants, []TenantSummary{{"12:30", 1}}) || !slices.Equal(r.Partitions[1].Tenants, r.Tenants) {
		t.Fatal(r)
	}
	o.DryRun = true
	o.Prefix = "20260511"
	r, err = Restore(t.Context(), o, filepath.Join(t.TempDir(), "empty"))
	check(t, err)
	data, err := json.Marshal(r)
	check(t, err)
	if !r.Verified || r.Rows != 0 || bytes.Count(data, []byte(`"tenants":[]`)) != 2 {
		t.Fatal(string(data))
	}
}
