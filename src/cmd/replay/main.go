// Command replay runs operations and faults on a cluster that it makes itself,
// and saves a run so that it can be repeated. It takes no credential.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"

	"voight/src/bound"
	"voight/src/lab"
	"voight/src/replay"
	"voight/src/replay/live"
)

const (
	noResult = 2
	usage    = `usage:
  replay run  --sequence <file> [--faults <file>] [--run-seed <number>] [--start <file>] [--bounds <file>] --out <directory>
  replay save --run <directory> --out <file>
  replay file <file> [--times <n>] [--bounds <file>] [--out <directory>]`
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	code, err := run(ctx, os.Args[1:], os.Stdout, os.Stderr)
	stop()
	if err != nil {
		fmt.Fprintln(os.Stderr, "replay:", err)
	}
	os.Exit(code)
}

func run(ctx context.Context, args []string, stdout, stderr io.Writer) (int, error) {
	if len(args) == 0 {
		return noResult, errors.New(usage)
	}
	fs := flag.NewFlagSet("replay "+args[0], flag.ContinueOnError)
	fs.SetOutput(stderr)
	out := fs.String("out", "", "where to write the result")
	bounds := fs.String("bounds", "", "a file of bound overrides, as for bin/verify")
	overrides := func() ([]bound.Override, error) {
		if *bounds == "" {
			return nil, nil
		}
		b, err := os.ReadFile(*bounds)
		if err != nil {
			return nil, err
		}
		return bound.ReadOverrides(b)
	}
	switch args[0] {
	case "run":
		sequence := fs.String("sequence", "", "a file with the operations")
		faults := fs.String("faults", "", "a file with the faults")
		start := fs.String("start", "", "a file with the resources to begin with, as in the start of a replay file")
		seed := fs.Int64("run-seed", 0, "a number that decides every random choice")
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
		in := live.Input{Sequence: s, RunSeed: *seed}
		if *faults != "" {
			if b, err = os.ReadFile(*faults); err != nil {
				return noResult, err
			}
			if in.Faults, err = replay.ReadFaults(b, s); err != nil {
				return noResult, err
			}
		}
		if *start != "" {
			if b, err = os.ReadFile(*start); err != nil {
				return noResult, err
			}
			if in.Start, err = replay.ReadStart(b); err != nil {
				return noResult, err
			}
		}
		if in.Bounds, err = overrides(); err != nil {
			return noResult, err
		}
		res, err := live.Run(ctx, in, *out, stderr)
		if err != nil {
			return noResult, err
		}
		for _, r := range res.Reasons {
			fmt.Fprintln(stdout, "-", r)
		}
		fmt.Fprintf(stdout, "exit %d, alarms: %d\n", res.Exit, len(res.Alarms))
		return res.Exit, nil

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
		limits, err := overrides()
		if err != nil {
			return noResult, err
		}
		return repeat(ctx, f, limits, *times, *out, stdout, stderr)
	}
	return noResult, errors.New(usage)
}

// repeat runs a file on a new cluster each time.
func repeat(ctx context.Context, f replay.File, bounds []bound.Override, times int, dir string, stdout, stderr io.Writer) (int, error) {
	if dir == "" {
		var err error
		if dir, err = os.MkdirTemp("", "voight-replay-"); err != nil {
			return noResult, err
		}
	}
	if v, _ := f.Versions.Kubernetes.Value(); v != lab.Kubernetes {
		return noResult, fmt.Errorf("%w: kubernetes %v cannot be obtained, only %s", replay.ErrVersion, v, lab.Kubernetes)
	}
	version, _ := f.Versions.Strimzi.Value()
	in := live.Input{Sequence: replay.Sequence{MaxWaitSeconds: f.MaxWaitSeconds, Operations: f.Operations}, Faults: f.Faults, RunSeed: f.RunSeed,
		Start: f.Resources, Strimzi: fmt.Sprint(version), Bounds: bounds}
	var runs [][]replay.Outcome
	for i := range times {
		res, err := live.Run(ctx, in, filepath.Join(dir, fmt.Sprintf("run-%d", i+1)), stderr)
		if err != nil {
			return noResult, fmt.Errorf("run %d of %d: %w", i+1, times, err)
		}
		if err := f.Versions.Same(res.Versions); err != nil {
			return noResult, err
		}
		runs = append(runs, res.Outcomes)
	}
	line, code := replay.Count(f.Expected, runs)
	fmt.Fprintln(stdout, line)
	return code, nil
}
