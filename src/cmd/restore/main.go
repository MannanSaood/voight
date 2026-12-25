// Command restore compares and reports on a drill. It cannot create a cluster
// yet, so drill and run check their input and end with exit code 2.
package main

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"os"

	"voight/src/restore/drill"
	"voight/src/restore/equivalence"
	"voight/src/restore/report"
)

const (
	noResult = 2
	usage    = `usage:
  restore drill   --file <file> --out <directory>
  restore run     --file <file> --out <directory>
  restore compare --run <directory>
  restore report  --run <directory>`
)

var errNoCluster = errors.New("the input is valid, but this version cannot create a disposable cluster. Nothing was run, and no other cluster was used")

func main() {
	code, err := run(os.Args[1:], os.Stdout, os.Stderr)
	if err != nil {
		fmt.Fprintln(os.Stderr, "restore:", err)
	}
	os.Exit(code)
}

func run(args []string, stdout, stderr io.Writer) (int, error) {
	if len(args) == 0 {
		return noResult, errors.New(usage)
	}
	fs := flag.NewFlagSet("restore "+args[0], flag.ContinueOnError)
	fs.SetOutput(stderr)
	switch args[0] {
	case "drill", "run":
		file := fs.String("file", "", "a file that describes the drill")
		out := fs.String("out", "", "where to write the result")
		if err := fs.Parse(args[1:]); err != nil {
			return noResult, nil // the flag package has already said why
		}
		if *file == "" || *out == "" || fs.NArg() > 0 {
			return noResult, errors.New(usage)
		}
		b, err := os.ReadFile(*file)
		if err != nil {
			return noResult, err
		}
		if _, err := drill.Read(b); err != nil {
			return noResult, err
		}
		return noResult, errNoCluster

	case "compare", "report":
		dir := fs.String("run", "", "the output directory of a drill")
		if err := fs.Parse(args[1:]); err != nil {
			return noResult, nil
		}
		if *dir == "" || fs.NArg() > 0 {
			return noResult, errors.New(usage)
		}
		if args[0] == "report" {
			r, err := report.Write(*dir)
			if err != nil {
				return noResult, err
			}
			fmt.Fprint(stdout, r.Page())
			return r.ExitCode(), nil
		}
		r, err := report.Compare(*dir)
		if err != nil {
			return noResult, err
		}
		fmt.Fprintf(stdout, "%s\ndifferences and unknown comparisons: %d\nmessages missing: %d\n", r.Result, len(r.Differences), len(r.Messages.Missing))
		for _, a := range r.Accepted {
			fmt.Fprintf(stdout, "accepted: %s, because %s\n", a.What, a.Why)
		}
		return map[string]int{equivalence.Equivalent: 0, equivalence.NotEquivalent: 1, equivalence.Unknown: 2}[r.Result], nil
	}
	return noResult, errors.New(usage)
}
