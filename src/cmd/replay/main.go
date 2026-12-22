// Command replay saves a run and checks the input of a new one. It cannot start
// a cluster yet, so run and file end with exit code 2. See design/operations.md.
package main

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"os"

	"totem/src/replay"
)

const (
	noResult = 2
	usage    = `usage:
  replay run  --sequence <file> [--faults <file>] [--run-seed <number>] --out <directory>
  replay save --run <directory> --out <file>
  replay file <file> [--times <n>]`
)

var errNoCluster = errors.New("the input is valid, but this version cannot create a disposable cluster. Nothing was run, and no other cluster was used")

func main() {
	code, err := run(os.Args[1:], os.Stderr)
	if err != nil {
		fmt.Fprintln(os.Stderr, "replay:", err)
	}
	os.Exit(code)
}

func run(args []string, stderr io.Writer) (int, error) {
	if len(args) == 0 {
		return noResult, errors.New(usage)
	}
	fs := flag.NewFlagSet("replay "+args[0], flag.ContinueOnError)
	fs.SetOutput(stderr)
	out := fs.String("out", "", "where to write the result")
	switch args[0] {
	case "run":
		sequence := fs.String("sequence", "", "a file with the operations")
		faults := fs.String("faults", "", "a file with the faults")
		fs.Int64("run-seed", 0, "a number that decides every random choice")
		if err := fs.Parse(args[1:]); err != nil {
			return noResult, nil // the flag package has already said why
		}
		if *sequence == "" || *out == "" || fs.NArg() > 0 {
			return noResult, errors.New(usage)
		}
		b, err := os.ReadFile(*sequence)
		if err != nil {
			return noResult, err
		}
		s, err := replay.ReadSequence(b)
		if err != nil {
			return noResult, err
		}
		if *faults != "" {
			if b, err = os.ReadFile(*faults); err != nil {
				return noResult, err
			}
			if _, err := replay.ReadFaults(b, s); err != nil {
				return noResult, err
			}
		}
		return noResult, errNoCluster

	case "save":
		dir := fs.String("run", "", "the output directory of a run")
		if err := fs.Parse(args[1:]); err != nil {
			return noResult, nil
		}
		if *dir == "" || *out == "" || fs.NArg() > 0 {
			return noResult, errors.New(usage)
		}
		b, err := replay.Save(*dir)
		if err != nil {
			return noResult, err
		}
		if err := os.WriteFile(*out, b, 0o644); err != nil {
			return noResult, err
		}
		return 0, nil

	case "file":
		times := fs.Int("times", 3, "how many times to repeat the run")
		if len(args) < 2 {
			return noResult, errors.New(usage)
		}
		if err := fs.Parse(args[2:]); err != nil {
			return noResult, nil
		}
		if *times < 1 || fs.NArg() > 0 {
			return noResult, errors.New(usage)
		}
		b, err := os.ReadFile(args[1])
		if err != nil {
			return noResult, err
		}
		f, err := replay.Read(b)
		if err != nil {
			return noResult, err
		}
		if err := f.Versions.Check(); err != nil {
			return noResult, err
		}
		return noResult, errNoCluster
	}
	return noResult, errors.New(usage)
}
