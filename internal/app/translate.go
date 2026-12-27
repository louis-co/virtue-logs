package app

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"unicode/utf8"

	"github.com/louis-co/open-vlogs/internal/translate"
)

// Converting a saved search must never execute it, even as a validation step.
func (a *App) translate(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 256<<10))
	if err != nil {
		http.Error(w, "cannot read translation request (maximum 256 KiB)", http.StatusRequestEntityTooLarge)
		return
	}
	var req struct{ Language, Input string }
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if !utf8.Valid(raw) || dec.Decode(&req) != nil || dec.Decode(new(any)) != io.EOF {
		http.Error(w, "expected one JSON object with language and input", http.StatusBadRequest)
		return
	}
	result, err := translate.Convert(req.Language, req.Input)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if int64(len(result.Query)) > a.cfg.Search.QueryLimit() {
		http.Error(w, "translated query exceeds -search.maxQueryLen", http.StatusBadRequest)
		return
	}
	sendJSON(w, result)
}
