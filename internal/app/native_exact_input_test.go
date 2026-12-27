package app

import (
	"testing"
	"time"

	"github.com/louis-co/open-vlogs/internal/ingest"
)

func TestNativeExactDebugAccess(t *testing.T) {
	a := database(t, Config{Access: &Access{users: []Identity{
		{token: "writer", Tenant: exactTenant, Write: true},
		{token: "reader", Tenant: exactTenant, Read: true},
		{token: "admin", Admin: true},
	}}})
	for _, tc := range []struct {
		name, auth, query, header string
		status                    int
	}{
		{"query", "writer", "&debug=1", "", 412},
		{"header", "writer", "", "1", 412},
		{"repeated", "writer", "&debug=0&debug=1", "", 412},
		{"masked-header", "writer", "&debug=0", "1", 412},
		{"admin", "admin", "&debug=1", "", 412},
		{"unauthenticated", "", "&debug=1", "", 401},
		{"forbidden", "reader", "", "1", 403},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := exactRequest(t, time.Now().UnixNano())
			req.auth = tc.auth
			req.path += tc.query
			if tc.header != "" {
				req.headers["VL-Debug"] = tc.header
			}
			checkExact(t, a, req, tc.status, 0)
		})
	}
	if st := a.cfg.DB.Status(); st.Rows != 0 || st.WALSyncs != 0 {
		t.Fatalf("debug reached storage: rows=%d syncs=%d", st.Rows, st.WALSyncs)
	}

	req := exactRequest(t, time.Now().UnixNano())
	req.auth = "writer"
	req.path += "&debug=0"
	checkExact(t, a, req, 200, 1)
	// Scoped ordinary writes must still suppress debug and store the row.
	req = exactRequest(t, time.Now().UnixNano())
	req.auth = "writer"
	delete(req.headers, ingest.NativeExactHeader)
	req.path += "&debug=1"
	req.headers["VL-Debug"] = "1"
	checkExact(t, a, req, 200, 1)
	if rows := a.cfg.DB.Status().Rows; rows != 2 {
		t.Fatalf("stored %d rows, want 2", rows)
	}
}
