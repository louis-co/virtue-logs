package main

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"
)

func TestCLI(t *testing.T) {
	var stdout, stderr bytes.Buffer
	call := func(q string, args ...string) int {
		stdout.Reset()
		stderr.Reset()
		return run(args, strings.NewReader(q), &stdout, &stderr)
	}
	if call("SELECT service FROM logs WHERE level='error'", "-from", "sql") != 0 || stdout.String() != `level:="error" | fields service`+"\n" || !strings.Contains(stderr.String(), "FROM logs") {
		t.Fatal(stdout.String(), stderr.String())
	}
	if call("", "-json", "-from", "logql", `{app="cart"} |= "bad"`) != 0 || !json.Valid(stdout.Bytes()) || stderr.Len() != 0 {
		t.Fatal(stdout.String(), stderr.String())
	}
	if call("DELETE FROM logs", "-from", "sql") != 1 || stdout.Len() != 0 || stderr.Len() == 0 {
		t.Fatal("invalid SQL returned a query")
	}
	if call("", "-help") != 0 || call("") != 2 || call("", "-badflag") != 2 {
		t.Fatal("usage")
	}
	if call(strings.Repeat(" ", (32<<10)+1), "-from", "sql") != 1 || stdout.Len() > 0 {
		t.Fatal("unbounded input")
	}
}
