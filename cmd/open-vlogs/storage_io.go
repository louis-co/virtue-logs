package main

import (
	"flag"

	"github.com/louis-co/open-vlogs/internal/store"
)

func (o *options) storageIOFlags(fs *flag.FlagSet) {
	r := store.DefaultReadOptions()
	o.storage.Reads = &r
	fs.BoolVar(&r.DisableFadvise, "filestream.disableFadvise", r.DisableFadvise, "disable sequential file hints for large background rewrites")
	fs.BoolVar(&r.DisableAdviseRandomRead, "fs.disableAdviseRandomRead", r.DisableAdviseRandomRead, "use normal operating-system readahead for query reads")
	fs.BoolVar(&r.DisableMincore, "fs.disableMincore", r.DisableMincore, "skip page residency checks for mapped columns")
	fs.BoolVar(&r.DisableMmap, "fs.disableMmap", r.DisableMmap, "use pread instead of bounded memory mappings for immutable columns")
	fs.IntVar(&r.MaxConcurrency, "fs.maxConcurrency", r.MaxConcurrency, "simultaneous local part reads, zero selects the CPU-based default")
}
