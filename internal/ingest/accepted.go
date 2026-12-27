package ingest

// Accepted counts rows in all successful flushes so far. A collector can
// checkpoint those rows even if a later flush on the same batch fails.
// Pending, skipped and refused rows never advance this count.
func (b *Batch) Accepted() int { return b.received }
