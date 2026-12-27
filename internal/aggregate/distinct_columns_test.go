package aggregate

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/louis-co/open-vlogs/internal/logdata"
	"github.com/louis-co/open-vlogs/internal/ql"
	"github.com/louis-co/open-vlogs/internal/store"
)

var testTenant = logdata.Tenant{Account: 7, Project: 11}
var testBaseTime = time.Date(2024, 1, 2, 0, 0, 0, 0, time.UTC)

func runColumnVsRow(t *testing.T, db *store.DB, query string, env ql.Env, start, end int64, tests []store.ColumnTest) ([]ql.Row, int64, int64) {
	t.Helper()
	colStage, err := Compile(query, env)
	if err != nil {
		t.Fatalf("Compile(%q): %v", query, err)
	}
	if colStage.ConsumeColumns == nil {
		t.Fatalf("expected ConsumeColumns for %q", query)
	}
	rowStage, err := Compile(query, env)
	if err != nil {
		t.Fatalf("Compile(%q): %v", query, err)
	}
	var colErr, rowErr error
	scanErr := db.ScanBlocks(t.Context(), testTenant, store.ScanOptions{Start: start, End: end}, func(b *store.ColumnBlock) error {
		s, err := b.SelectTime(start, end)
		if err != nil {
			return err
		}
		if len(tests) > 0 {
			s, err = b.Match(s, tests)
			if err != nil {
				return err
			}
		}
		if s.Len() == 0 {
			return nil
		}
		if colErr == nil {
			colErr = colStage.ConsumeColumns(b, s)
		}
		if rowErr == nil {
			rows, err := b.Rows(s, rowStage.Needs, false)
			if err != nil {
				return err
			}
			_, rowErr = rowStage.Apply(rows)
		}
		return nil
	})
	if scanErr != nil {
		t.Fatalf("ScanBlocks(%q): %v", query, scanErr)
	}
	if (colErr != nil) != (rowErr != nil) {
		t.Fatalf("query %q: colErr=%v rowErr=%v", query, colErr, rowErr)
	}
	if colErr != nil {
		return nil, 0, 0
	}
	colRows, err := colStage.Finish()
	if err != nil {
		t.Fatalf("col Finish(%q): %v", query, err)
	}
	rowRows, err := rowStage.Finish()
	if err != nil {
		t.Fatalf("row Finish(%q): %v", query, err)
	}
	if !reflect.DeepEqual(colRows, rowRows) {
		t.Fatalf("query %q mismatch:\ncol=%v\nrow=%v", query, colRows, rowRows)
	}
	return colRows, 0, 0
}

func openTestStore(t testing.TB, rows []logdata.Row, hotRows []logdata.Row, packed *logdata.PackedRows) *store.DB {
	t.Helper()
	db, err := store.Open(t.TempDir(), store.Options{
		Now:               func() time.Time { return testBaseTime.Add(48 * time.Hour) },
		DisableBackground: true,
		CacheBytes:        32 << 20,
		CacheMisses:       1,
		HotBytes:          16 << 20,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Error(err)
		}
	})
	for start := 0; start < len(rows); start += 1024 {
		batch := rows[start:min(start+1024, len(rows))]
		if err := db.Write(t.Context(), testTenant, batch); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	if len(hotRows) > 0 {
		if err := db.Write(t.Context(), testTenant, hotRows); err != nil {
			t.Fatal(err)
		}
	}
	if packed != nil {
		if err := db.WritePacked(t.Context(), testTenant, packed); err != nil {
			t.Fatal(err)
		}
	}
	return db
}

func makeRow(ns int64, fields map[string]string) logdata.Row {
	if fields["_msg"] == "" {
		fields["_msg"] = "m"
	}
	if fields["_stream"] == "" {
		fields["_stream"] = `{s="a"}`
	}
	fields["_time"] = logdata.FormatTime(ns)
	fields["_stream_id"] = logdata.StreamID(testTenant, fields["_stream"])
	return logdata.Row{Time: ns, Fields: fields}
}

func buildPackedBatch(rows []logdata.Row) *logdata.PackedRows {
	nameSet := map[string]int{}
	var names []string
	for _, r := range rows {
		for k, v := range r.Fields {
			if k == "_time" || k == "_stream_id" || v == "" {
				continue
			}
			if _, ok := nameSet[k]; !ok {
				nameSet[k] = len(names)
				names = append(names, k)
			}
		}
	}
	slices.Sort(names)
	for i, n := range names {
		nameSet[n] = i
	}
	p := &logdata.PackedRows{Names: names}
	for _, r := range rows {
		var keys []string
		for k, v := range r.Fields {
			if k == "_time" || k == "_stream_id" || v == "" {
				continue
			}
			keys = append(keys, k)
		}
		slices.Sort(keys)
		var stats logdata.FieldStats
		for _, k := range keys {
			v := r.Fields[k]
			p.Data = append(p.Data, v...)
			p.Fields = append(p.Fields, logdata.PackedField{Name: uint32(nameSet[k]), End: uint32(len(p.Data))})
			if k != "_msg" && k != "_stream" {
				stats.Add(k, v)
			}
		}
		size := stats.Size(r.Fields["_msg"], logdata.FormatTime(r.Time), r.Fields["_stream"], logdata.StreamID(testTenant, r.Fields["_stream"]))
		p.Rows = append(p.Rows, logdata.PackedRow{Time: r.Time, End: uint32(len(p.Fields)), Size: uint32(size)})
	}
	return p
}

func TestDistinctAndExtremaDifferential(t *testing.T) {
	rng := rand.New(rand.NewPCG(19, 37))
	collections := []string{"app.bsky.feed.post", "app.bsky.feed.like", "app.bsky.feed.repost", "app.bsky.graph.follow", "app.bsky.graph.block"}
	devices := []string{"", "", "phone-a", "phone-b", "phone-c", "tablet-d"}
	dates := []string{"2024-01-02", "2024-01-03"}
	noncanon := []string{"01", "1", "+1", "-0", "0", "1.0", "1s", "1000ms", "1KiB", "1024B", " 1 ", "01a", "1a", ""}
	cycle := []string{"0", "-", "+1", "0"}
	ips := []string{"10.0.0.2", "10.0.0.10", "192.168.1.1", "2001:db8::1"}
	tsText := []string{"2024-01-02T00:00:00Z", "2024-01-02T00:00:00+02:00", "2024-01-02T01:00:00.5Z"}
	bigNum := []string{"9007199254740992", "9007199254740993", "9007199254740992.0"}
	const baseUID = uint64(435_090_000_000_000_100)

	const sealedN = 2600
	sealed := make([]logdata.Row, sealedN)
	for i := range sealed {
		ns := testBaseTime.Add(time.Duration(i) * time.Second).UnixNano()
		uid := strconv.FormatUint(baseUID+uint64(rng.IntN(400)), 10)
		region := strconv.Itoa(rng.IntN(160))
		coll := collections[rng.IntN(len(collections))]
		dev := devices[rng.IntN(len(devices))]
		did := fmt.Sprintf("did:plc:%024x", rng.IntN(180))
		f := map[string]string{
			"_msg":       "event",
			"_stream":    fmt.Sprintf(`{coll=%q}`, coll),
			"user_id":    uid,
			"region":     region,
			"collection": coll,
			"event_date": dates[i*len(dates)/sealedN],
			"const_col":  "steady-value",
			"width":      strconv.Itoa(1000 + rng.IntN(600)),
			"small_key":  strconv.Itoa(rng.IntN(300)),
			"did":        did,
			"url":        fmt.Sprintf("https://www.example.invalid/page/%03d?hit=%05d", rng.IntN(100), i),
			"noncanon":   noncanon[i%len(noncanon)],
			"cycle":      cycle[i%len(cycle)],
			"ip":         ips[i%len(ips)],
			"ts_text":    tsText[i%len(tsText)],
			"big_num":    bigNum[i%len(bigNum)],
		}
		if dev != "" {
			f["device"] = dev
		}
		if i%5 == 0 {
			f["sparse_text"] = fmt.Sprintf("sp-%d", i%17)
		}
		if i%3 == 0 {
			f["phrase"] = fmt.Sprintf("phrase-%02d", rng.IntN(40))
		}
		sealed[i] = makeRow(ns, f)
	}

	// Unsealed hot batch with out-of-order timestamps and noncanonical overlaps.
	hot := []logdata.Row{
		makeRow(testBaseTime.Add(3000*time.Second+500).UnixNano(), map[string]string{
			"user_id": "01", "region": "0", "collection": collections[0], "event_date": "2024-01-01",
			"const_col": "steady-value", "width": "01000", "small_key": "0", "did": "did:plc:hot1",
			"cycle": "+", "noncanon": "1", "ip": "10.0.0.1", "ts_text": "2023-12-31T23:59:59Z", "big_num": "9007199254740991",
		}),
		makeRow(testBaseTime.Add(2990*time.Second).UnixNano(), map[string]string{
			"user_id": "1", "region": "0", "collection": collections[1], "event_date": "2024-01-04",
			"const_col": "steady-value", "width": "1000", "small_key": "1", "did": "did:plc:hot2",
			"device": "phone-a", "cycle": "-", "noncanon": "01", "url": "https://a.invalid/0",
		}),
	}
	packedRows := []logdata.Row{
		makeRow(testBaseTime.Add(3100*time.Second+777).UnixNano(), map[string]string{
			"user_id": strconv.FormatUint(baseUID, 10), "region": "159", "collection": collections[2],
			"event_date": "2024-01-03", "const_col": "steady-value", "width": "1599", "small_key": "299",
			"did": "did:plc:packed", "device": "tablet-d", "cycle": "+1", "noncanon": "1000ms",
		}),
		makeRow(testBaseTime.Add(3050*time.Second).UnixNano(), map[string]string{
			"user_id": "", "region": "159", "collection": collections[2],
			"event_date": "2024-01-02", "const_col": "steady-value", "width": "999", "small_key": "299",
			"did": "did:plc:packed", "cycle": "0",
		}),
	}
	db := openTestStore(t, sealed, hot, buildPackedBatch(packedRows))

	queries := []string{
		"stats count_uniq(user_id) u",
		"stats count_uniq(user_id) limit 1 u1, count_uniq(user_id) limit 5 u5, count_uniq_hash(user_id) h, count_uniq_hash(user_id) limit 3 h3",
		"stats count_uniq(event_date) d, count_uniq(device) dev, count_uniq(missing) m, count_uniq(const_col) c, count_uniq(width) w, count_uniq(noncanon) nc, count_uniq(_stream) st, count_uniq(_stream_id) sid",
		"stats min(event_date) lo, max(event_date) hi",
		"stats min(device) dlo, max(device) dhi, min(missing) mlo, max(missing) mhi, min(const_col) clo, max(const_col) chi",
		"stats min(width) wlo, max(width) whi, min(user_id) ulo, max(user_id) uhi",
		"stats min(noncanon) nlo, max(noncanon) nhi, min(cycle) clo, max(cycle) chi",
		"stats min(ip) ilo, max(ip) ihi, min(ts_text) tlo, max(ts_text) thi, min(big_num) blo, max(big_num) bhi",
		"stats min(_time) earliest, max(_time) latest, sum_len(const_col) sl, count_uniq(_time) ut",
		"stats by (region) count_uniq(user_id) users, count_uniq(user_id) limit 3 top3, count_uniq_hash(user_id) h, count() n",
		"stats by (collection) count() n, count_uniq(did) users, count_uniq(device) devs, min(event_date) lo, max(event_date) hi, min(width) wlo, max(width) whi, min(cycle) clo, max(cycle) chi, min(_time) tlo, max(_time) thi",
		"stats by (device) count_uniq(user_id) users, count_uniq(sparse_text) sp, min(url) min_url, max(url) max_url",
		"stats by (did) min(_time) earliest, max(_time) latest, count_uniq(collection) cols, count_uniq(const_col) c, min(const_col) m",
		"stats by (missing) count_uniq(user_id) u, min(event_date) lo, max(event_date) hi",
		"stats by (const_col) count_uniq(user_id) u, min(event_date) lo, max(event_date) hi",
		"stats by (small_key) count_uniq(user_id) u, min(width) lo, max(width) hi",
		"stats by (phrase) min(url) url, max(noncanon) nc, count() n",
	}

	modes := []struct {
		name       string
		start, end int64
		tests      []store.ColumnTest
	}{
		{"full", 0, 0, nil},
		{"subrange", testBaseTime.Add(300 * time.Second).UnixNano(), testBaseTime.Add(2200 * time.Second).UnixNano(), nil},
		{"filtered_noncontiguous", 0, 0, []store.ColumnTest{{Field: "device", Accept: func(v string) bool { return v != "" }}}},
		{"empty", testBaseTime.Add(99 * time.Hour).UnixNano(), testBaseTime.Add(100 * time.Hour).UnixNano(), nil},
	}

	env := ql.Env{Compile: exact}
	for _, mode := range modes {
		t.Run(mode.name, func(t *testing.T) {
			for _, q := range queries {
				runColumnVsRow(t, db, q, env, mode.start, mode.end, mode.tests)
			}
		})
	}
}

func TestDistinctAndExtremaEligibilityAndMixedPaths(t *testing.T) {
	// Verify acceptsColumns eligibility boundaries.
	accepted := []string{
		"stats count_uniq(user_id)",
		"stats count_uniq(user_id) limit 10",
		"stats count_uniq_hash(user_id) limit 5",
		"stats by (region) count() n, count_uniq(user_id) u, min(event_date) lo, max(event_date) hi",
	}
	for _, q := range accepted {
		s, err := Compile(q, ql.Env{Compile: exact})
		if err != nil || s.ConsumeColumns == nil {
			t.Fatalf("expected ConsumeColumns for %q: err=%v", q, err)
		}
	}
	rejected := []string{
		"stats count_uniq(a, b)",
		"stats count_uniq(a) if (x:=1)",
		"stats by (region:10) count_uniq(a)",
		"stats by (_time:1m) count_uniq(a)",
		"stats by (a, b) count_uniq(c)",
		"running_stats min(a)",
		"total_stats max(a)",
	}
	for _, q := range rejected {
		s, err := Compile(q, ql.Env{Compile: exact})
		if err != nil {
			t.Fatalf("Compile(%q): %v", q, err)
		}
		if s.ConsumeColumns != nil {
			t.Fatalf("did not expect ConsumeColumns for %q", q)
		}
	}

	// Mixed Apply + ConsumeColumns on the same stage:
	// prior non-ISO _time, prior cross-class min/max, prior noncanonical count_uniq.
	rows := make([]logdata.Row, 64)
	for i := range rows {
		ns := testBaseTime.Add(time.Duration(i) * time.Second).UnixNano()
		rows[i] = makeRow(ns, map[string]string{
			"k":     "g",
			"num":   strconv.Itoa(1 + i%5),
			"cycle": []string{"0", "-", "+1", "0"}[i%4],
		})
	}
	db := openTestStore(t, rows, nil, nil)

	q := "stats by (k) count_uniq(num) u, min(_time) tlo, max(_time) thi, min(cycle) clo, max(cycle) chi"
	colStage, err := Compile(q, ql.Env{})
	if err != nil {
		t.Fatal(err)
	}
	rowStage, err := Compile(q, ql.Env{})
	if err != nil {
		t.Fatal(err)
	}
	prefix := []ql.Row{
		{Time: 0, Fields: map[string]string{"k": "g", "num": "01", "_time": "not-a-timestamp", "cycle": "+1"}},
		{Time: 0, Fields: map[string]string{"k": "g", "num": "1", "_time": "2024-01-02T00:00:10+02:00", "cycle": "-"}},
	}
	if _, err := colStage.Apply(prefix); err != nil {
		t.Fatal(err)
	}
	if _, err := rowStage.Apply(prefix); err != nil {
		t.Fatal(err)
	}
	err = db.ScanBlocks(t.Context(), testTenant, store.ScanOptions{}, func(b *store.ColumnBlock) error {
		s, err := b.SelectTime(0, 0)
		if err != nil {
			return err
		}
		if err := colStage.ConsumeColumns(b, s); err != nil {
			return err
		}
		blockRows, err := b.Rows(s, rowStage.Needs, false)
		if err != nil {
			return err
		}
		_, err = rowStage.Apply(blockRows)
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	gotCol, err := colStage.Finish()
	if err != nil {
		t.Fatal(err)
	}
	gotRow, err := rowStage.Finish()
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(gotCol, gotRow) {
		t.Fatalf("mixed path mismatch:\ncol=%v\nrow=%v", gotCol, gotRow)
	}
	// Verify "01" and "1" stayed distinct in count_uniq (5 canonical values 1..5 + "01" = 6).
	if gotCol[0].Fields["u"] != "6" {
		t.Fatalf("expected 6 distinct values including 01, got %v", gotCol[0].Fields)
	}
}

func TestDistinctAndExtremaMemoryBudgetAndCancel(t *testing.T) {
	rows := make([]logdata.Row, 200)
	for i := range rows {
		ns := testBaseTime.Add(time.Duration(i) * time.Second).UnixNano()
		rows[i] = makeRow(ns, map[string]string{
			"k":    strconv.Itoa(i % 4),
			"uid":  fmt.Sprintf("user-%04d", i),
			"wide": strings.Repeat("x", 64+(i%50)),
			"num":  strconv.Itoa(100 + i),
		})
	}
	db := openTestStore(t, rows, nil, nil)

	// Tight budgets must fail early, matching row pipeline error behavior.
	for _, tc := range []struct {
		query  string
		budget int64
	}{
		{"stats count_uniq(uid) u", 1200},
		{"stats count_uniq_hash(uid) u", 1200},
		{"stats by (k) count_uniq(uid) u", 3000},
		{"stats min(wide) lo, max(wide) hi", 1080},
		{"stats min(_time) lo, max(_time) hi", 1040},
		{"stats min(num) lo, max(num) hi", 1028},
	} {
		colStage, err := Compile(tc.query, ql.Env{MaxBytes: tc.budget})
		if err != nil {
			t.Fatal(err)
		}
		var colErr error
		_ = db.ScanBlocks(t.Context(), testTenant, store.ScanOptions{}, func(b *store.ColumnBlock) error {
			s, err := b.SelectTime(0, 0)
			if err != nil {
				return err
			}
			colErr = colStage.ConsumeColumns(b, s)
			return colErr
		})
		if colErr == nil || !strings.Contains(colErr.Error(), "memory budget") {
			t.Fatalf("%q budget=%d: expected memory budget error, got %v", tc.query, tc.budget, colErr)
		}
	}

	// Cancelled context stops promptly.
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	s, err := Compile("stats by (k) count_uniq(uid) u", ql.Env{Context: ctx})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled on Compile, got %v, %v", s.Name, err)
	}
	ctx2, cancel2 := context.WithCancel(t.Context())
	s2, err := Compile("stats by (k) count_uniq(uid) u", ql.Env{Context: ctx2})
	if err != nil {
		t.Fatal(err)
	}
	cancel2()
	var runErr error
	_ = db.ScanBlocks(t.Context(), testTenant, store.ScanOptions{}, func(b *store.ColumnBlock) error {
		sel, err := b.SelectTime(0, 0)
		if err != nil {
			return err
		}
		runErr = s2.ConsumeColumns(b, sel)
		return runErr
	})
	if !errors.Is(runErr, context.Canceled) {
		t.Fatalf("expected context.Canceled on ConsumeColumns, got %v", runErr)
	}
}

func benchWorkloadDB(b *testing.B, kind string, n int) *store.DB {
	b.Helper()
	rng := rand.New(rand.NewPCG(42, 99))
	rows := make([]logdata.Row, n)
	switch kind {
	case "hits":
		models := []string{"", "", "", "phone-a", "phone-b", "phone-c", "tablet-d"}
		domains := []string{"google", "search", "inventory", "catalog"}
		const baseUID = uint64(435_090_000_000_000_100)
		for i := range rows {
			ns := testBaseTime.Add(time.Duration(i) * (48 * time.Hour) / time.Duration(n)).UnixNano()
			when := logdata.FormatTime(ns)
			uid := strconv.FormatUint(baseUID+uint64(rng.IntN(max(1, n/4))), 10)
			model := models[rng.IntN(len(models))]
			domain := domains[rng.IntN(len(domains))]
			f := map[string]string{
				"_msg":             "hit",
				"_stream":          fmt.Sprintf(`{AdvEngineID="%d",CounterID="%d"}`, rng.IntN(6), 20+rng.IntN(64)),
				"EventDate":        when[:10],
				"UserID":           uid,
				"RegionID":         strconv.Itoa(rng.IntN(160)),
				"MobilePhoneModel": model,
				"ResolutionWidth":  strconv.Itoa(1280 + rng.IntN(640)),
				"URL":              fmt.Sprintf("https://www.%s.invalid/page/%03d?hit=%07d", domain, rng.IntN(1000), i),
			}
			if rng.IntN(4) != 0 {
				f["SearchPhrase"] = fmt.Sprintf("test phrase %02d", rng.IntN(64))
			}
			rows[i] = makeRow(ns, f)
		}
	case "jetstream":
		colls := []string{"app.bsky.feed.post", "app.bsky.feed.post", "app.bsky.feed.post", "app.bsky.feed.repost", "app.bsky.feed.like", "app.bsky.feed.like", "app.bsky.feed.like", "app.bsky.graph.follow", "app.bsky.graph.block"}
		ops := []string{"create", "create", "create", "create", "create", "create", "create", "create", "update", "delete"}
		for i := range rows {
			ns := testBaseTime.Add(time.Duration(i)*(24*time.Hour)/time.Duration(n) + 123*time.Microsecond).UnixNano()
			did := fmt.Sprintf("did:plc:%024x", rng.IntN(max(10, n/12)))
			coll := colls[rng.IntN(len(colls))]
			op := ops[rng.IntN(len(ops))]
			rows[i] = makeRow(ns, map[string]string{
				"_msg":              "commit",
				"_stream":           fmt.Sprintf(`{commit.collection=%q,commit.operation=%q,kind="commit"}`, coll, op),
				"did":               did,
				"commit.collection": coll,
				"commit.operation":  op,
			})
		}
	}
	return openTestStore(b, rows, nil, nil)
}

func BenchmarkDistinctAndExtremaColumns(b *testing.B) {
	const n = 40000
	hitsDB := benchWorkloadDB(b, "hits", n)
	jetDB := benchWorkloadDB(b, "jetstream", n)

	cases := []struct {
		name  string
		db    *store.DB
		query string
		tests []store.ColumnTest
	}{
		{"q05_unique", hitsDB, "stats count_uniq(UserID) users", nil},
		{"q07_dates", hitsDB, "stats min(EventDate) earliest, max(EventDate) latest", nil},
		{"q09_regions", hitsDB, "stats by (RegionID) count_uniq(UserID) users", nil},
		{"q11_devices", hitsDB, "stats by (MobilePhoneModel) count_uniq(UserID) users", []store.ColumnTest{{Field: "MobilePhoneModel", Accept: func(v string) bool { return v != "" }}}},
		{"q2_creators", jetDB, "stats by (commit.collection) count() n, count_uniq(did) users", []store.ColumnTest{{Field: "commit.operation", Accept: func(v string) bool { return v == "create" }}}},
		{"q4_earliest", jetDB, "stats by (did) min(_time) earliest", []store.ColumnTest{{Field: "commit.operation", Accept: func(v string) bool { return v == "create" }}, {Field: "commit.collection", Accept: func(v string) bool { return v == "app.bsky.feed.post" }}}},
		{"q5_activity", jetDB, "stats by (did) min(_time) tmin, max(_time) tmax", []store.ColumnTest{{Field: "commit.operation", Accept: func(v string) bool { return v == "create" }}, {Field: "commit.collection", Accept: func(v string) bool { return v == "app.bsky.feed.post" }}}},
		{"q22_search", hitsDB, "stats by (SearchPhrase) min(URL) url, count() n", []store.ColumnTest{{Field: "SearchPhrase", Accept: func(v string) bool { return v != "" }}, {Field: "URL", Literal: "google", Accept: func(v string) bool { return strings.Contains(v, "google") }}}},
		{"persisted", hitsDB, "stats count() n, count_uniq(_stream) streams, min(_time) earliest, max(_time) latest", nil},
	}

	for _, tc := range cases {
		runPath := func(useCols bool) []ql.Row {
			st, err := Compile(tc.query, ql.Env{})
			if err != nil {
				b.Fatal(err)
			}
			err = tc.db.ScanBlocks(b.Context(), testTenant, store.ScanOptions{}, func(blk *store.ColumnBlock) error {
				s, err := blk.SelectTime(0, 0)
				if err != nil {
					return err
				}
				if len(tc.tests) > 0 {
					s, err = blk.Match(s, tc.tests)
					if err != nil {
						return err
					}
				}
				if s.Len() == 0 {
					return nil
				}
				if useCols {
					return st.ConsumeColumns(blk, s)
				}
				rows, err := blk.Rows(s, st.Needs, false)
				if err != nil {
					return err
				}
				_, err = st.Apply(rows)
				return err
			})
			if err != nil {
				b.Fatal(err)
			}
			out, err := st.Finish()
			if err != nil {
				b.Fatal(err)
			}
			return out
		}
		want := runPath(false)
		if got := runPath(true); !reflect.DeepEqual(got, want) {
			b.Fatalf("%s mismatch:\ncol=%v\nrow=%v", tc.name, got, want)
		}
		for _, useCols := range []bool{true, false} {
			mode := "row"
			if useCols {
				mode = "col"
			}
			b.Run(tc.name+"/"+mode, func(b *testing.B) {
				b.ReportAllocs()
				for b.Loop() {
					if got := runPath(useCols); len(got) != len(want) {
						b.Fatal("unexpected length")
					}
				}
			})
		}
	}
}
