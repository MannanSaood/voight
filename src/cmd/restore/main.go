// Command restore runs a restore drill on disposable clusters that it makes
// itself, compares and reports. See docs/restore.md.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"syscall"

	"voight/src/restore/drill"
	"voight/src/restore/drill/live"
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

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	code, err := run(ctx, os.Args[1:], os.Stdout, os.Stderr)
	stop()
	if err != nil {
		fmt.Fprintln(os.Stderr, "restore:", err)
	}
	os.Exit(code)
}

func run(ctx context.Context, args []string, stdout, stderr io.Writer) (int, error) {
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
		f, err := drill.Read(b)
		if err != nil {
			return noResult, err
		}
		code, err := live.Run(ctx, f, *out, stderr)
		if err != nil || args[0] == "drill" {
			return code, err
		}
		r, err := report.Write(*out)
		if err != nil {
			return noResult, err
		}
		fmt.Fprint(stdout, r.Page())
		return r.ExitCode(), nil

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
