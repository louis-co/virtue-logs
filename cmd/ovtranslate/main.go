// ovtranslate writes a LogsQL query to stdout without executing it.
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"

	"github.com/louis-co/open-vlogs/internal/buildinfo"
	"github.com/louis-co/open-vlogs/internal/translate"
)

func main() { os.Exit(run(os.Args[1:], os.Stdin, os.Stdout, os.Stderr)) }

func run(args []string, in io.Reader, out, diagnostics io.Writer) int {
	flags := flag.NewFlagSet("ovtranslate", flag.ContinueOnError)
	flags.SetOutput(diagnostics)
	version := flags.Bool("version", false, "print the build version")
	language := flags.String("from", "", "source language, sql or logql")
	structured := flags.Bool("json", false, "write a JSON object containing the query and any warnings")
	flags.Usage = func() {
		fmt.Fprintln(diagnostics, "Usage: ovtranslate -from sql|logql [-json] [query]")
		fmt.Fprintln(diagnostics, "Read a single query from standard input when the argument is omitted.")
		flags.PrintDefaults()
	}
	if err := flags.Parse(args); err != nil {
		if err == flag.ErrHelp {
			return 0
		}
		return 2
	}
	if *version {
		fmt.Fprintln(out, "ovtranslate", buildinfo.Version)
		return 0
	}
	if *language == "" || flags.NArg() > 1 {
		flags.Usage()
		return 2
	}
	query := flags.Arg(0)
	if flags.NArg() == 0 {
		raw, err := io.ReadAll(io.LimitReader(in, (32<<10)+1))
		if err != nil {
			fmt.Fprintln(diagnostics, err)
			return 1
		}
		query = string(raw)
	}
	result, err := translate.Convert(*language, query)
	if err != nil {
		fmt.Fprintln(diagnostics, err)
		return 1
	}
	if *structured {
		enc := json.NewEncoder(out)
		enc.SetEscapeHTML(false)
		err = enc.Encode(result)
	} else {
		for _, warning := range result.Warnings {
			fmt.Fprintln(diagnostics, "warning:", warning)
		}
		_, err = fmt.Fprintln(out, strings.TrimSpace(result.Query))
	}
	if err != nil {
		fmt.Fprintln(diagnostics, err)
		return 1
	}
	return 0
}
