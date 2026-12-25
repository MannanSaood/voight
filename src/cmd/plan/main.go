// Command plan writes an upgrade plan, runs it on a disposable cluster that it
// makes itself, and reports. It only reads your cluster. See docs/plan.md.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"time"

	corpus "voight/facts"
	"voight/src/access"
	"voight/src/plan/build"
	"voight/src/plan/facts"
	"voight/src/plan/report"
	"voight/src/plan/shadow/live"
	"voight/src/snapshot"
)

const (
	noResult = 2
	usage    = `usage:
  plan build  --target <file> --out <file> (--from-snapshot <file> | --namespace <name> --cluster <name> --kube-config <file> --kafka-config <file>)
  plan shadow --plan <file> --from-snapshot <file> --out <directory> [--with-rollback] [--max-wait <seconds>]
  plan report --run <directory> --out <directory>`
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	code, err := run(ctx, os.Args[1:], os.Stdout, os.Stderr)
	stop()
	if err != nil {
		fmt.Fprintln(os.Stderr, "plan:", err)
	}
	os.Exit(code)
}

func run(ctx context.Context, args []string, stdout, stderr io.Writer) (int, error) {
	if len(args) == 0 {
		return noResult, errors.New(usage)
	}
	flags := flag.NewFlagSet("plan "+args[0], flag.ContinueOnError)
	flags.SetOutput(stderr)
	out := flags.String("out", "", "where to write the result")
	switch args[0] {
	case "build":
		target := flags.String("target", "", "a file with the wanted versions and the window")
		from := flags.String("from-snapshot", "", "read a saved snapshot, and contact no cluster")
		namespace := flags.String("namespace", "", "the namespace of the cluster")
		cluster := flags.String("cluster", "", "the name of the Kafka resource")
		kubeConfig := flags.String("kube-config", "", "a file with the verifier's Kubernetes credential")
		kafkaConfig := flags.String("kafka-config", "", "a file with the verifier's Kafka credential")
		if err := flags.Parse(args[1:]); err != nil {
			return noResult, nil // the flag package has already said why
		}
		live := *namespace != "" && *cluster != "" && *kubeConfig != "" && *kafkaConfig != ""
		if *target == "" || *out == "" || flags.NArg() > 0 || (*from != "") == live {
			return noResult, errors.New(usage)
		}
		b, err := os.ReadFile(*target)
		if err != nil {
			return noResult, err
		}
		t, err := build.ReadTarget(b)
		if err != nil {
			return noResult, err
		}
		set, err := facts.Load(corpus.Files)
		if err != nil {
			return noResult, err
		}
		s, err := take(ctx, *from, *namespace, *cluster, *kubeConfig, *kafkaConfig)
		if err != nil {
			return noResult, err
		}
		p, err := build.Make(s, t, set)
		if err != nil {
			return noResult, err
		}
		if b, err = json.MarshalIndent(p, "", "  "); err != nil {
			return noResult, err
		}
		if err := os.WriteFile(*out, append(b, '\n'), 0o644); err != nil {
			return noResult, err
		}
		fmt.Fprintf(stdout, "%s, %d steps\n", p.Verdict, len(p.Steps))
		for _, r := range p.Reasons {
			fmt.Fprintln(stdout, "-", r.Text)
			if r.Source != nil {
				fmt.Fprintln(stdout, "  ", *r.Source)
			}
		}
		return p.ExitCode(), nil

	case "shadow":
		file := flags.String("plan", "", "a plan that says go")
		from := flags.String("from-snapshot", "", "the snapshot that the plan was built from")
		back := flags.Bool("with-rollback", false, "also run every reversible step back")
		maxWait := flags.Int64("max-wait", 0, "seconds to wait for a checkpoint whose bound is not known")
		if err := flags.Parse(args[1:]); err != nil {
			return noResult, nil
		}
		if *file == "" || *from == "" || *out == "" || flags.NArg() > 0 {
			return noResult, errors.New(usage)
		}
		b, err := os.ReadFile(*file)
		if err != nil {
			return noResult, err
		}
		p, err := build.Read(b)
		if err != nil {
			return noResult, err
		}
		if p.Verdict != build.Go {
			return noResult, fmt.Errorf("the plan says %s, and only a plan that says %s is run", p.Verdict, build.Go)
		}
		original, err := take(ctx, *from, "", "", "", "")
		if err != nil {
			return noResult, err
		}
		code, err := live.Run(ctx, live.Input{Plan: p, Original: original, Rollback: *back, MaxWait: *maxWait}, *out, stderr)
		if err == nil {
			fmt.Fprintf(stdout, "wrote %s, exit %d\n", *out, code)
		}
		return code, err

	case "report":
		dir := flags.String("run", "", "the output directory of a shadow run")
		if err := flags.Parse(args[1:]); err != nil {
			return noResult, nil
		}
		if *dir == "" || *out == "" || flags.NArg() > 0 {
			return noResult, errors.New(usage)
		}
		set, err := facts.Load(corpus.Files)
		if err != nil {
			return noResult, err
		}
		e, err := report.Write(*dir, *out, set)
		if err != nil {
			return noResult, err
		}
		fmt.Fprint(stdout, e.Page())
		return e.ExitCode(), nil
	}
	return noResult, errors.New(usage)
}

func take(ctx context.Context, from, namespace, cluster, kubeConfig, kafkaConfig string) (*snapshot.Snapshot, error) {
	if from != "" {
		f, err := os.Open(from)
		if err != nil {
			return nil, err
		}
		defer f.Close()
		return snapshot.Read(f)
	}
	client, err := access.New(namespace, kubeConfig, kafkaConfig)
	if err != nil {
		return nil, err
	}
	defer client.Close()
	return client.Collect(ctx, cluster, time.Now()), nil
}
