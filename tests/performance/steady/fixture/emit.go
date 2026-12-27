//go:build ignore

// Built inside a temporary archive of VictoriaMetrics/logs-benchmark by
// generate.sh. No generator or generator dependencies enter the server.
package main

import (
	"bufio"
	"fmt"
	"os"
	"strconv"
	"time"

	"github.com/VictoriaMetrics/logs-benchmark/internal/source/synthetic"
)

func run() error {
	if len(os.Args) != 2 {
		return fmt.Errorf("expected a row count")
	}
	n, err := strconv.Atoi(os.Args[1])
	if err != nil || n < 5000 || n > 25000000 {
		return fmt.Errorf("expected 5,000 to 25,000,000 rows")
	}
	w := bufio.NewWriterSize(os.Stdout, 1<<20)
	fleet := synthetic.NewFleet(1, 125, 40)
	var streams [8]*synthetic.Generator
	for i := range streams {
		streams[i] = synthetic.New(fleet, int64(1+i))
	}
	t := time.Date(2024, 1, 2, 0, 0, 0, 123000, time.UTC)
	line := make([]byte, 0, 2048)
	// Fixed interleaving of the eight seeded sources. As in backfill
	// mode, event timestamps advance independently of transport rate.
	for i := range n {
		rec := streams[i%len(streams)].Next()
		line = synthetic.AppendJSON(line[:0], rec, t.Add(time.Duration(i)*time.Millisecond))
		if _, err = w.Write(append(line, '\n')); err != nil {
			return err
		}
	}
	return w.Flush()
}
func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
