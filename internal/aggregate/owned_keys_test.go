package aggregate

import (
	"strings"
	"testing"
	"unsafe"

	"github.com/louis-co/open-vlogs/internal/ql"
)

func TestWindowOwnsFieldKeys(t *testing.T) {
	for _, name := range []string{"running_stats", "total_stats"} {
		t.Run(name, func(t *testing.T) {
			src := "kv" + strings.Repeat("x", 1<<20)
			pool := ql.NewMemoryPool(1024)
			env := ql.Env{Context: t.Context(), Memory: pool.Begin()}
			defer env.Memory.Release()
			stage, err := Compile(name+" count() n", env)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := stage.Apply([]ql.Row{{Fields: map[string]string{src[:1]: src[1:2]}}}); err != nil {
				t.Fatal(err)
			}
			out, err := stage.Finish()
			if err != nil || len(out) != 1 || out[0].Fields["k"] != "v" || out[0].Fields["n"] != "1" {
				t.Fatal(out, err)
			}
			for k, v := range out[0].Fields {
				if unsafe.StringData(k) == unsafe.StringData(src) || unsafe.StringData(v) == unsafe.StringData(src[1:]) {
					t.Fatal("window pinned a source message")
				}
			}
		})
	}
}
