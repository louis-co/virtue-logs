package query_test

import (
	"encoding/json"
	"fmt"
	"net/url"
	"testing"
	"time"
)

// The lookup is deliberately outside the rolling tail interval. A fresh
// lookup on the next tick must see it without inheriting the history cutoff.
func compareTailLookup(t *testing.T, pair [2]server, name, selector string) {
	for _, s := range pair {
		t.Run(s.label, func(t *testing.T) {
			const path = "/insert/jsonline?_stream_fields=app"
			ap := "tail" + name
			at := time.Now().UTC().Add(-time.Second)
			event := func(age time.Duration, kind, id, tag string) string {
				return fmt.Sprintf(`{"_time":%q,"app":%q,"kind":%q,"id":%q,"tag":%q,"_msg":%q}`+"\n", at.Add(-age).Format(time.RFC3339Nano), ap, kind, id, tag, kind)
			}
			s.write(t, path, primary, event(2*time.Second, "source", ap+"start", "ready")+
				event(time.Minute, "lookup", ap+"start", "initial")+
				event(0, "source", ap, "pending"))
			s.write(t, path, other, event(time.Minute, "lookup", ap, "wrong tenant"))
			s.write(t, "/internal/force_flush", tenant{}, "")
			v := url.Values{"query": {"app:=" + ap + " kind:=source " + selector + " | fields _time,_msg,id,detail.tag"}, "offset": {"0s"}, "start_offset": {"10s"}, "refresh_interval": {"100ms"}}
			res := s.query(t, "GET", "tail", v, primary)
			defer res.Body.Close()
			if res.StatusCode != 200 {
				t.Fatalf("tail %q HTTP %d", v.Get("query"), res.StatusCode)
			}
			// Wait for a row that can only have come from the first tick.
			dec := json.NewDecoder(res.Body)
			var first map[string]string
			if err := dec.Decode(&first); err != nil || first["id"] != ap+"start" {
				t.Fatalf("missing first tick: %v, %v", first, err)
			}
			s.write(t, path, primary, event(time.Minute, "lookup", ap, "active"))
			s.write(t, "/internal/force_flush", tenant{}, "")
			var r map[string]string
			if err := dec.Decode(&r); err != nil {
				t.Fatal(err)
			}
			ts, err := time.Parse(time.RFC3339Nano, r["_time"])
			if err != nil || !ts.Equal(at) || r["id"] != ap || r["_msg"] != "source" || name == "join" && r["detail.tag"] != "active" {
				t.Fatalf("tail lookup returned %v", r)
			}
		})
	}
}
