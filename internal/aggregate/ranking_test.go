package aggregate

import (
	"errors"
	"strconv"
	"testing"

	"github.com/louis-co/open-vlogs/internal/logdata"
	"github.com/louis-co/open-vlogs/internal/ql"
	"github.com/louis-co/open-vlogs/internal/store"
)

func TestRankingDictionaryExtrema(t *testing.T) {
	rows := make([]logdata.Row, 64)
	for i := range rows {
		rows[i] = makeRow(testBaseTime.UnixNano()+int64(i), map[string]string{
			"x":   [...]string{"-Infinity", "-bar", "50abc", "-bar"}[i%4],
			"pad": [...]string{"-5", "10", "-Inf "}[i%3],
			"tie": [...]string{"Inf", "+Inf", "inf", "-Inf"}[i%4],
			"v":   [...]string{"NaN", "1"}[i%2],
		})
	}
	db := openTestStore(t, rows, nil, nil)
	if err := db.ScanBlocks(t.Context(), testTenant, store.ScanOptions{}, func(b *store.ColumnBlock) error {
		v, err := b.Column("x")
		if err != nil {
			return err
		}
		if v.Codes() == nil {
			t.Fatal("expected dictionary")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name, query string
		env         ql.Env
		want        map[string]string
	}{
		{"cycle", "stats min(x) lo, max(x) hi", ql.Env{}, map[string]string{"lo": "50abc", "hi": "-bar"}},
		{"padded", "stats min(pad) lo, max(pad) hi", ql.Env{}, map[string]string{"lo": "-5", "hi": "-Inf "}},
		{"first-tie", "stats min(tie) lo, max(tie) hi", ql.Env{}, map[string]string{"lo": "-Inf", "hi": "Inf"}},
		{"computed", "stats min(v) lo, max(v) hi", ql.Env{FloatColumns: map[string]bool{"v": true}}, map[string]string{"lo": "1", "hi": "1"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, _, _ := runColumnVsRow(t, db, tc.query, tc.env, 0, 0, nil)
			checkFields(t, got[0], tc.want)
		})
	}
}

func TestRankingComputedExtrema(t *testing.T) {
	env := ql.Env{FloatColumns: map[string]bool{"v": true, "w": true}, Compile: exact}
	rows := []ql.Row{
		{Fields: map[string]string{"v": "NaN", "w": "NaN", "y": "-5", "part": "0"}},
		{Fields: map[string]string{"v": "NaN", "w": "1", "y": "10", "part": "0"}},
	}
	for _, tc := range []struct {
		name, query string
		want        map[string]string
	}{
		{"all-nan", "stats min(v,y) lo, max(v,y) hi, max(y,v) rev", map[string]string{"lo": "-5", "hi": "NaN", "rev": "NaN"}},
		{"mixed", "stats min(w,y) lo, max(w,y) hi, max(w) single", map[string]string{"lo": "-5", "hi": "10", "single": "1"}},
		{"conditional", "stats min(w) if (part:=0) lo, max(w) if (part:=0) hi", map[string]string{"lo": "1", "hi": "NaN"}},
		{"both", "stats min(v,w) lo, max(v,w) hi", map[string]string{"lo": "1", "hi": "NaN"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := execute(t, stage(t, tc.query, env), rows)
			checkFields(t, got[0], tc.want)
		})
	}
}

func TestRankingComputedBudget(t *testing.T) {
	// max(prefix*) normally retains just the winner. Each additional
	// computed column needs its own all-NaN state, even without a winner.
	row := ql.Row{Fields: make(map[string]string)}
	env := ql.Env{FloatColumns: make(map[string]bool), MaxBytes: 4096}
	for i := range 64 {
		name := "v" + strconv.Itoa(i)
		row.Fields[name] = "NaN"
		env.FloatColumns[name] = true
	}
	s := stage(t, "stats max(v*) hi", env)
	if _, err := s.Apply([]ql.Row{row}); !errors.Is(err, ql.ErrMemory) {
		t.Fatalf("expected memory budget error, got %v", err)
	}
}
