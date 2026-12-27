package logdata

import "testing"

func BenchmarkFlattenJSON(b *testing.B) {
	for _, tc := range []struct{ name, input string }{
		{"Flat", `{"_time":"2026-12-25T12:34:56.123456789Z","level":"info","service":"gateway","zone":"eu-west","_msg":"request completed","status":200,"elapsed":0.00012,"trace":"5deef2b1c4924ab0","cache":true}`},
		{"Nested", `{"_time":1798200000123456789,"service":"gateway","zone":"eu-west","_msg":"request completed","http":{"method":"POST","status":201,"request":{"body":{"bytes":421}}},"network":{"peer":{"ip":"192.0.2.24"}},"ok":true}`},
		{"Escaped", `{"_time":1798200000123456789,"service":"gateway","_msg":"request {\"status\":201,\"path\":\"/méxico\"}\n","trace":"5deef2b1c4924ab0","ok":true}`},
		{"Structured", `{"_time":1798200000123456789,"service":"gateway","_msg":"received \"quote\" and \n","tags":["west","canary"],"members":[{"b":2,"a":1}],"ok":true}`},
	} {
		b.Run(tc.name, func(b *testing.B) {
			src := []byte(tc.input)
			b.SetBytes(int64(len(src)))
			b.ReportAllocs()
			for b.Loop() {
				row, err := FlattenJSON(src, nil)
				if err != nil || row["_msg"] == "" {
					b.Fatalf("missing message: %v", err)
				}
			}
		})
	}
}

func BenchmarkStream(b *testing.B) {
	fields := map[string]string{"service": "gateway", "zone": "eu-west", "node": "1", "container": "main"}
	keys := []string{"zone", "node", "service", "container"}
	b.ReportAllocs()
	for b.Loop() {
		if Stream(fields, keys) == "" {
			b.Fatal("empty stream")
		}
	}
}
