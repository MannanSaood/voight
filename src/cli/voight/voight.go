// Package voight is the voight command, which holds all the others.
package voight

import (
	"bytes"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"os"
	"runtime/debug"
	"strings"

	"github.com/MannanSaood/voight/deploy"
	"github.com/MannanSaood/voight/src/access"
	"github.com/MannanSaood/voight/src/bound"
	"github.com/MannanSaood/voight/src/cli/plan"
	"github.com/MannanSaood/voight/src/cli/replay"
	"github.com/MannanSaood/voight/src/cli/restore"
	"github.com/MannanSaood/voight/src/cli/verify"
	"github.com/MannanSaood/voight/src/report"
	"github.com/MannanSaood/voight/src/snapshot"
	"github.com/MannanSaood/voight/src/why"
)

const noResult = 2

const usage = `Voight tells you where a Kafka cluster differs from its Strimzi resources, and why.

  voight demo            Try it on a recorded problem. Needs no cluster
  voight setup           Print a script that gives Voight read-only access
  voight why [name]      Explain what is wrong, with everything or with one name
  voight check           The full report. --ci is for pipelines

These work on throwaway clusters, never on yours:

  voight plan            Rehearse an upgrade
  voight restore         Test your backup and restore scripts
  voight replay          Repeat a failure

Add --help to a command to see its options.
`

// recordings are the demos, in the order in which they are listed.
var recordings = []struct{ name, seed, about string }{
	{"retention", "seed-1", "a topic that deletes messages after a second"},
	{"permission", "seed-2", "a permission that nobody declared"},
	{"old-ca", "seed-3", "a client that trusts an old certificate"},
	{"expiry", "seed-4", "a certificate that is not being renewed"},
}

// Command returns the command. The recordings hold fixtures/seeds.
func Command(files fs.FS) func(context.Context, []string, io.Writer, io.Writer) (int, error) {
	return func(ctx context.Context, args []string, stdout, stderr io.Writer) (int, error) {
		if len(args) == 0 {
			_, err := io.WriteString(stdout, usage)
			return 0, err
		}
		rest := args[1:]
		switch args[0] {
		case "help", "--help", "-h":
			_, err := io.WriteString(stdout, usage)
			return 0, err
		case "version", "--version":
			version := "unknown"
			if b, ok := debug.ReadBuildInfo(); ok {
				version = b.Main.Version
			}
			_, err := fmt.Fprintln(stdout, "voight", version)
			return 0, err
		case "demo":
			return demo(files, rest, stdout)
		case "setup":
			return setup(rest, stdout, stderr)
		case "why":
			return explain(ctx, rest, stdout, stderr)
		case "check":
			more, err := connection(rest)
			if err != nil {
				return noResult, err
			}
			return verify.Run(ctx, append(more, rest...), stdout, stderr)
		case "plan":
			return plan.Run(ctx, rest, stdout, stderr)
		case "restore":
			return restore.Run(ctx, rest, stdout, stderr)
		case "replay":
			return replay.Run(ctx, rest, stdout, stderr)
		}
		return noResult, fmt.Errorf("there is no command %q. Run voight to see them", args[0])
	}
}

func demo(files fs.FS, args []string, stdout io.Writer) (int, error) {
	pick := recordings[0]
	if len(args) > 0 {
		found := false
		for _, r := range recordings {
			if r.name == args[0] {
				pick, found = r, true
			}
		}
		if !found {
			return noResult, fmt.Errorf("there is no demo %q", args[0])
		}
	}
	b, err := fs.ReadFile(files, "fixtures/seeds/"+pick.seed+"/snapshot.json")
	if err != nil {
		return noResult, err
	}
	s, err := snapshot.Read(bytes.NewReader(b))
	if err != nil {
		return noResult, err
	}
	r, err := report.Build(s, report.Options{})
	if err != nil {
		return noResult, err
	}
	fmt.Fprintf(stdout, "This is a recording of a test cluster on which the problem was made on purpose.\n\n")
	if err := why.Write(stdout, s, r, ""); err != nil {
		return noResult, err
	}
	fmt.Fprintln(stdout, "\nMore recordings:")
	for _, r := range recordings {
		if r.name != pick.name {
			fmt.Fprintf(stdout, "  voight demo %-11s %s\n", r.name, r.about)
		}
	}
	return 0, nil
}

func setup(args []string, stdout, stderr io.Writer) (int, error) {
	flags := flag.NewFlagSet("voight setup", flag.ContinueOnError)
	flags.SetOutput(stderr)
	namespace := flags.String("namespace", "", "the namespace of the cluster")
	cluster := flags.String("cluster", "", "the name of the Kafka resource")
	listener := flags.String("listener", "tls", "a listener that takes client certificates")
	bootstrap := flags.String("bootstrap", "", "the listener's address, if the one in the Kafka resource cannot be reached from here")
	if err := flags.Parse(args); err != nil {
		return helped(err), nil
	}
	if *namespace == "" || *cluster == "" || flags.NArg() > 0 {
		return noResult, errors.New("usage: voight setup --namespace <name> --cluster <name> [--listener <name>] [--bootstrap <address>] > setup.sh")
	}
	script, err := deploy.Setup(*namespace, *cluster, *listener, *bootstrap)
	if err != nil {
		return noResult, err
	}
	_, err = io.WriteString(stdout, script)
	return 0, err
}

func explain(ctx context.Context, args []string, stdout, stderr io.Writer) (int, error) {
	source, err := access.ReadSource(access.SourceFile)
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return noResult, err
	}
	flags := flag.NewFlagSet("voight why", flag.ContinueOnError)
	flags.SetOutput(stderr)
	flags.StringVar(&source.Namespace, "namespace", source.Namespace, "the namespace of the cluster")
	flags.StringVar(&source.Cluster, "cluster", source.Cluster, "the name of the Kafka resource")
	flags.StringVar(&source.KubeConfig, "kube-config", source.KubeConfig, "a file with the verifier's Kubernetes credential")
	flags.StringVar(&source.KafkaConfig, "kafka-config", source.KafkaConfig, "a file with the verifier's Kafka credential")
	flags.StringVar(&source.Ledger, "ledger", source.Ledger, "a file that remembers how long each difference has been open")
	flags.StringVar(&source.From, "from-snapshot", "", "read a saved snapshot, and contact no cluster")
	bounds := flags.String("bounds", "", "a file of bound overrides")
	// The name may come before the options or after them.
	name := ""
	for rest := args; ; {
		if err := flags.Parse(rest); err != nil {
			return helped(err), nil
		}
		if flags.NArg() == 0 {
			break
		}
		if name != "" {
			return noResult, fmt.Errorf("one name at a time, got %q and %q", name, flags.Arg(0))
		}
		name, rest = flags.Arg(0), flags.Args()[1:]
	}
	if source.From != "" {
		source.Ledger = "" // a recording says nothing about how long something is open now
	} else if source.Namespace == "" || source.Cluster == "" || source.KubeConfig == "" || source.KafkaConfig == "" {
		return noResult, errors.New("no cluster is set up here. Run \"voight setup\" first, or \"voight demo\" to try it without one")
	}
	options := report.Options{Ledger: source.Ledger}
	if *bounds != "" {
		b, err := os.ReadFile(*bounds)
		if err != nil {
			return noResult, err
		}
		if options.Overrides, err = bound.ReadOverrides(b); err != nil {
			return noResult, err
		}
	}
	s, err := source.Take(ctx)
	if err != nil {
		return noResult, err
	}
	if side := report.SideUnread(s); side != "" {
		return noResult, fmt.Errorf("the %s side of the cluster could not be read at all", side)
	}
	r, err := report.Build(s, options)
	if err != nil {
		return noResult, err
	}
	for _, m := range r.Warnings {
		fmt.Fprintln(stderr, "Warning:", m)
	}
	if err := why.Write(stdout, s, r, name); err != nil {
		return noResult, err
	}
	return 0, nil
}

// connection returns the options that .voight/config.json stands for. They come
// first, so that one given by the user wins.
func connection(args []string) ([]string, error) {
	for _, a := range args {
		a = strings.TrimPrefix(a, "-") // -x and --x are the same
		if strings.HasPrefix(strings.TrimPrefix(a, "-"), "from-snapshot") || strings.HasPrefix(strings.TrimPrefix(a, "-"), "engine") {
			return nil, nil
		}
	}
	s, err := access.ReadSource(access.SourceFile)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	return []string{"--namespace", s.Namespace, "--cluster", s.Cluster, "--kube-config", s.KubeConfig,
		"--kafka-config", s.KafkaConfig, "--ledger", s.Ledger}, err
}

func helped(err error) int {
	if errors.Is(err, flag.ErrHelp) {
		return 0
	}
	return noResult
}
