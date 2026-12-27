package predicate

import (
	"testing"
	"time"

	"github.com/louis-co/open-vlogs/internal/logdata"
	"github.com/louis-co/open-vlogs/internal/ql"
)

func TestTimePrecisionAndAges(t *testing.T) {
	now := time.Date(2026, time.June, 2, 12, 1, 2, 345678912, time.UTC)
	ns := now.UnixNano()
	hour := int64(time.Hour)
	for _, tc := range []struct {
		text       string
		start, end int64
	}{
		{"1h", ns - hour, ns}, {"=1h", ns - hour, ns}, {"-1h", ns - hour, ns},
		{"<1h", ns - hour + 1, ns}, {"<=1h", ns - hour, ns},
		{">1h", 0, ns - hour}, {">=1h", 0, ns - hour + 1},
		{"offset 1h", 0, ns - hour}, {"1h offset 30m", ns - hour - hour/2, ns - hour/2},
		{"1h offset -1h", ns, ns + hour},
		{"[now-1h,now)", ns - hour, ns}, {"(now-1h,now]", ns - hour + 1, ns + 1},
		{"[1h,0s)", ns - hour, ns}, {"[-1h,0s)", ns - hour, ns},
		{"now", ns, ns + 1}, {"now-1h", ns - hour, ns - hour + 1},
		{"2.5d15m42.345s", ns - int64(60*time.Hour+15*time.Minute+42345*time.Millisecond), ns},
		{"2026-06-02T12:01:02.345678912Z", ns, ns + 1},
		{"2026-06-02T12:01:02.345678Z", ns - 912, ns + 88},
		{"2026-06-02T12:01:02.345Z", ns - 678912, ns + 321088},
		{"[1780315200123456789,1780315200123456790)", 1780315200123456789, 1780315200123456790},
		{"[1780315200.123456789,1780315200.123456790)", 1780315200123456789, 1780315200123456790},
		{"[1780315200123456,1780315200123456]", 1780315200123456000, 1780315200123457000},
	} {
		t.Run(tc.text, func(t *testing.T) {
			f := mustCompile(t, "_time:"+tc.text, ql.Env{Now: now})
			if f.Start != tc.start || f.End != tc.end {
				t.Fatalf("got [%d,%d) want [%d,%d)", f.Start, f.End, tc.start, tc.end)
			}
			for _, ts := range []int64{tc.start - 1, tc.start, tc.start + 1, tc.end - 1, tc.end, tc.end + 1, ns} {
				want := (tc.start == 0 || ts >= tc.start) && (tc.end == 0 || ts < tc.end)
				for _, r := range []ql.Row{{Time: ts, Fields: map[string]string{"_time": logdata.FormatTime(ts)}}, {Fields: map[string]string{"_time": logdata.FormatTime(ts)}}} {
					if got := f.Match(r); got != want {
						t.Errorf("row %v got %t want %t", r, got, want)
					}
				}
			}
		})
	}
}

func TestTimeCalendarAndTimezone(t *testing.T) {
	zone := time.FixedZone("test", 5*3600+30*60)
	env := ql.Env{Now: time.Date(2026, 4, 25, 10, 0, 0, 0, zone)}
	for _, tc := range []struct{ query, start, end string }{
		{"2024Z", "2024-01-01T00:00:00Z", "2025-01-01T00:00:00Z"},
		{"2024-02Z", "2024-02-01T00:00:00Z", "2024-03-01T00:00:00Z"},
		{"2024-02-29", "2024-02-28T18:30:00Z", "2024-02-29T18:30:00Z"},
		{"2024-02-29+05:30", "2024-02-28T18:30:00Z", "2024-02-29T18:30:00Z"},
		{"2024-02-07:00", "2024-02-01T07:00:00Z", "2024-03-01T07:00:00Z"},
		{"2024-02-29T15-07:00", "2024-02-29T22:00:00Z", "2024-02-29T23:00:00Z"},
		{"2024-02-29T15:59:59+02:30", "2024-02-29T13:29:59Z", "2024-02-29T13:30:00Z"},
		{`["2024-02-01Z","2024-02-29Z"]`, "2024-02-01T00:00:00Z", "2024-03-01T00:00:00Z"},
		{"[2024-02Z,2024-03Z) offset 1w", "2024-01-25T00:00:00Z", "2024-02-23T00:00:00Z"},
	} {
		f := mustCompile(t, "_time:"+tc.query, env)
		if start, end := logdata.FormatTime(f.Start), logdata.FormatTime(f.End); start != tc.start || end != tc.end {
			t.Errorf("%s got [%s,%s) want [%s,%s)", tc.query, start, end, tc.start, tc.end)
		}
	}
	// Sunday in UTC and Monday in the server's configured current offset.
	r := ql.Row{Time: time.Date(2026, 5, 31, 23, 0, 0, 0, time.UTC).UnixNano()}
	for q, want := range map[string]bool{
		"week_range[Mon,Fri]": true, "week_range[Mon,Fri] offset 0h": false,
		"week_range(Sun,Sat) offset 2h": true, "week_range[Sun,Sun] offset 0h": true,
		"day_range[04:30,12:00)": true, "day_range(04:30,12:00)": false,
		"day_range[23:00,24:00) offset 0h": true, "day_range[23:00,24:00) offset 1h": false,
		"day_range[20:00,23:00] offset 0h": true, "day_range[20:00,23:00) offset 0h": false,
	} {
		f := mustCompile(t, "_time:"+q, env)
		if f.Match(r) != want {
			t.Errorf("%s at %s want %t", q, logdata.FormatTime(r.Time), want)
		}
	}
}

func TestTimeZeroSentinel(t *testing.T) {
	f := mustCompile(t, "_time:[1970-01-01Z,1970-01-01T01Z)", ql.Env{})
	if f.Start != 0 || f.Match(ql.Row{Time: -1}) || !f.Match(ql.Row{Fields: map[string]string{"_time": "1970-01-01T00:00:00Z"}}) {
		t.Fatal("zero scan sentinel weakened predicate")
	}
	if f.Match(ql.Row{}) || f.Match(ql.Row{Fields: map[string]string{"_time": "invalid"}}) {
		t.Fatal("invalid time treated as epoch")
	}
}
