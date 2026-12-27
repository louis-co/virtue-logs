package main

import (
	"testing"

	"github.com/louis-co/open-vlogs/internal/store"
)

func TestStorageIOFlags(t *testing.T) {
	o, err := parseOptions()
	if err != nil {
		t.Fatal(err)
	}
	if o.storage.Reads == nil || *o.storage.Reads != store.DefaultReadOptions() {
		t.Fatal("unexpected file defaults", o.storage.Reads)
	}
	o, err = parseOptions("-filestream.disableFadvise", "-fs.disableAdviseRandomRead=false", "-fs.disableMincore", "-fs.disableMmap", "-fs.maxConcurrency=3")
	if err != nil {
		t.Fatal(err)
	}
	want := store.ReadOptions{MaxConcurrency: 3, DisableMmap: true, DisableMincore: true, DisableFadvise: true}
	if o.storage.Reads == nil || *o.storage.Reads != want {
		t.Fatal("storage flags lost", o.storage.Reads)
	}
	if _, err := parseOptions("-fs.maxConcurrency=unlimited"); err == nil {
		t.Fatal("accepted invalid concurrency")
	}
}
