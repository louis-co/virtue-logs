package predicate

import (
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/louis-co/open-vlogs/internal/ql"
)

func TestFrozenMembership(t *testing.T) {
	at := time.Unix(1800000000, 0).UTC()
	query := `_time:1h _stream:{service in(cart,api)} _stream_id:in(kind:=seed | fields _stream_id) actor:in(key:in(kind:=seed | fields id) | fields name) not x:in(kind:=missing | fields val)`
	want := []Lookup{
		{Query: "kind:=seed | fields _stream_id", Values: []string{strings.Repeat("A", 48)}},
		{Query: "key:in(kind:=seed | fields id) | fields name", Values: []string{"*", "x|y", "alice"}},
		{Query: "kind:=missing | fields val"},
	}
	calls := 0
	env := ql.Env{Now: at, Context: t.Context(), Query: func(body string) (ql.Result, error) {
		if calls >= len(want) || body != want[calls].Query {
			t.Fatalf("unexpected lookup %q", body)
		}
		field := []string{"_stream_id", "name", "val"}[calls]
		res := ql.Result{Columns: []string{field}}
		for _, v := range want[calls].Values {
			row := ql.Row{Fields: map[string]string{field: v}}
			res.Rows = append(res.Rows, row, row)
		}
		calls++
		return res, nil
	}}
	initial, inputs, err := CompileWithLookups(query, env, nil)
	if err != nil || calls != 3 || !reflect.DeepEqual(inputs, want) {
		t.Fatalf("inputs %q, %d calls, %v", inputs, calls, err)
	}
	env.Query = func(string) (ql.Result, error) { t.Fatal("replay ran a query"); return ql.Result{}, nil }
	for range 2 {
		retry, got, err := CompileWithLookups(query, env, inputs)
		if err != nil || !reflect.DeepEqual(got, want) {
			t.Fatalf("replay %q, %v", got, err)
		}
		for _, tc := range []struct {
			app, actor string
			age        time.Duration
			pass       bool
		}{
			{"cart", "alice", time.Minute, true}, {"cart", "*", time.Minute, true}, {"cart", "x|y", time.Minute, true},
			{"other", "alice", time.Minute, false}, {"cart", "bob", time.Minute, false}, {"cart", "alice", 2 * time.Hour, false},
		} {
			r := ql.Row{Time: at.Add(-tc.age).UnixNano(), Fields: map[string]string{"_stream_id": strings.Repeat("a", 48), "_stream": `{service="` + tc.app + `"}`, "actor": tc.actor}}
			if initial.Match(r) != tc.pass || retry.Match(r) != tc.pass {
				t.Errorf("bad match %+v", tc)
			}
		}
	}
	for _, bad := range [][]Lookup{inputs[:0], inputs[:2], inputs[1:], append(inputs, Lookup{}), {inputs[1], inputs[0], inputs[2]}} {
		if _, _, err := CompileWithLookups(query, env, bad); !errors.Is(err, errLookup) {
			t.Errorf("accepted mismatched inputs %+v, %v", bad, err)
		}
	}
	env.MaxBytes = 1
	if _, _, err := CompileWithLookups(query, env, inputs); err == nil {
		t.Fatal("ignored replay memory budget")
	}
}
