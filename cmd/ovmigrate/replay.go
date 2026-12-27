package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"

	"github.com/louis-co/open-vlogs/internal/migrate"
)

type replayOptions struct{ manifest string }

func (o *replayOptions) register(fs *flag.FlagSet) {
	fs.Func("replay-queries", "compare a read-only JSON query manifest, exit 2 on differences (docs/query-replay.md)", func(path string) error {
		if path == "" || o.manifest != "" {
			return errors.New("expected one manifest path")
		}
		o.manifest = path
		return nil
	})
}

func (o replayOptions) validate(fs *flag.FlagSet) error {
	if o.manifest == "" {
		return nil
	}
	var err error
	fs.Visit(func(f *flag.Flag) {
		switch f.Name {
		case "source", "destination", "replay-queries", "timeout", "json":
		default:
			err = errors.New("-replay-queries only accepts -source, -destination, -timeout and -json")
		}
	})
	return err
}

func runReplay(ctx context.Context, c options, get func(string) string, out, diag io.Writer) int {
	enc := json.NewEncoder(out)
	report := func(r migrate.ReplayReport) error {
		if c.json {
			return enc.Encode(struct {
				Type string `json:"type"`
				migrate.ReplayReport
			}{"request", r})
		}
		_, err := fmt.Fprintf(out, "request=%d api=%s equal=%t source_items=%d destination_items=%d\n", r.Request, r.API, r.Equal, r.Source, r.Destination)
		return err
	}
	s, err := migrate.Replay(ctx, migrate.ReplayConfig{Manifest: c.manifest, SourceURL: c.SourceURL, DestinationURL: c.DestinationURL, Timeout: c.Timeout}, get, report)
	equal := err == nil && s.Different == 0
	var outputErr error
	if c.json {
		outputErr = enc.Encode(struct {
			Type     string `json:"type"`
			Mode     string `json:"mode"`
			Complete bool   `json:"complete"`
			Equal    bool   `json:"equal"`
			migrate.ReplaySummary
		}{"summary", "replay", err == nil, equal, s})
	} else {
		_, outputErr = fmt.Fprintf(out, "replay complete=%t equal=%t compared=%d different=%d\n", err == nil, equal, s.Compared, s.Different)
	}
	if err != nil {
		fmt.Fprintln(diag, "ovmigrate:", err)
		return 1
	}
	if outputErr != nil {
		fmt.Fprintln(diag, "ovmigrate: cannot write replay summary")
		return 1
	}
	if !equal {
		return 2
	}
	return 0
}
