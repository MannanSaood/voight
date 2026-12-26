// Command verify compares what a cluster declares with what it does. It only
// reads. See docs/ci.md.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"voight/src/access"
	"voight/src/adapters/second"
	"voight/src/bound"
	"voight/src/report"
	"voight/src/snapshot"
	"voight/src/strictjson"
	"voight/src/watch"
)

const noResult = 2

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	code, err := run(ctx, os.Args[1:], os.Stdout, os.Stderr)
	if err != nil {
		fmt.Fprintln(os.Stderr, "verify:", err)
	}
	stop()
	os.Exit(code)
}

func run(ctx context.Context, args []string, stdout, stderr io.Writer) (int, error) {
	fs := flag.NewFlagSet("verify", flag.ContinueOnError)
	fs.SetOutput(stderr)
	namespace := fs.String("namespace", "", "the namespace of the cluster")
	cluster := fs.String("cluster", "", "the name of the Kafka resource")
	kubeConfig := fs.String("kube-config", "", "a file with the verifier's Kubernetes credential")
	engine := fs.String("engine", "strimzi", "strimzi or "+second.Engine)
	connection := fs.String("connection", "", "for --engine "+second.Engine+": a file that says how to reach the model")
	kafkaConfig := fs.String("kafka-config", "", "a file with the verifier's Kafka credential")
	save := fs.String("save-snapshot", "", "write the snapshot to this file")
	from := fs.String("from-snapshot", "", "read a saved snapshot, and contact no cluster")
	checks := fs.String("checks", "", "run only these checks, separated by commas: "+strings.Join(report.Checks(), ","))
	output := fs.String("output", "text", "json or text")
	ledgerPath := fs.String("ledger", "", "a file that remembers how long each divergence has been open")
	bounds := fs.String("bounds", "", "a file of bound overrides")
	ci := fs.Bool("ci", false, "JSON on standard output, text on standard error, and exit code 1 if a difference is found")
	loop := fs.Bool("watch", false, "keep running, and print one line for each change")
	interval := fs.Int("interval", 0, "seconds between runs, for --watch")
	if err := fs.Parse(args); err != nil {
		return noResult, nil // the flag package has already said why
	}
	switch {
	case fs.NArg() > 0:
		return noResult, fmt.Errorf("unexpected argument %q", fs.Arg(0))
	case *output != "json" && *output != "text":
		return noResult, fmt.Errorf("--output is %q, want json or text", *output)
	case *engine != "strimzi" && *engine != second.Engine:
		return noResult, fmt.Errorf("--engine is %q, want strimzi or %s", *engine, second.Engine)
	case *engine == "strimzi" && *connection != "":
		return noResult, errors.New("--connection is only for --engine " + second.Engine)
	case *engine == second.Engine && (*connection == "") == (*from == ""):
		return noResult, errors.New("--engine " + second.Engine + " needs --connection or --from-snapshot, and not both")
	case *engine == second.Engine && (*namespace != "" || *cluster != "" || *kubeConfig != "" || *kafkaConfig != "" || *checks != "" || *loop):
		return noResult, errors.New("--engine " + second.Engine + " does not take the options of a Kafka cluster, --checks or --watch")
	case *engine == "strimzi" && *from == "" && (*namespace == "" || *cluster == "" || *kubeConfig == "" || *kafkaConfig == ""):
		return noResult, errors.New("--namespace, --cluster, --kube-config and --kafka-config are required")
	case *loop && (*interval < 1 || *ledgerPath == "" || *from != "" || *ci):
		return noResult, errors.New("--watch needs --interval and --ledger, and cannot be used with --from-snapshot or --ci")
	}

	options := report.Options{Ledger: *ledgerPath}
	if *checks != "" {
		options.Checks = strings.Split(*checks, ",")
	}
	if *bounds != "" {
		data, err := os.ReadFile(*bounds)
		if err != nil {
			return noResult, err
		}
		if options.Overrides, err = bound.ReadOverrides(data); err != nil {
			return noResult, err
		}
	}

	if *engine == second.Engine {
		s, err := readSecond(ctx, *connection, *from)
		if err != nil {
			return noResult, err
		}
		if err := writeFile(*save, s.Write); err != nil {
			return noResult, err
		}
		r, err := s.Report(options)
		if err != nil {
			return noResult, err
		}
		return show(r, *ci, *output, stdout, stderr)
	}

	var client *access.Client
	if *from == "" {
		var err error
		if client, err = access.New(*namespace, *kubeConfig, *kafkaConfig); err != nil {
			return noResult, err
		}
		defer client.Close()
	}
	take := func(ctx context.Context) (*snapshot.Snapshot, error) {
		if client == nil {
			f, err := os.Open(*from)
			if err != nil {
				return nil, err
			}
			defer f.Close()
			return snapshot.Read(f)
		}
		return client.Collect(ctx, *cluster, time.Now()), nil
	}

	if *loop {
		return watchLoop(ctx, client, take, options, time.Duration(*interval)*time.Second, stdout)
	}

	s, err := take(ctx)
	if err != nil {
		return noResult, err
	}
	if err := writeFile(*save, s.Write); err != nil {
		return noResult, err
	}
	if side := report.SideUnread(s); side != "" {
		return noResult, fmt.Errorf("the %s side of the cluster could not be read at all", side)
	}
	r, err := report.Build(s, options)
	if err != nil {
		return noResult, err
	}
	return show(r, *ci, *output, stdout, stderr)
}

func readSecond(ctx context.Context, connection, from string) (*second.State, error) {
	if from != "" {
		f, err := os.Open(from)
		if err != nil {
			return nil, err
		}
		defer f.Close()
		return second.Load(f)
	}
	c, err := second.ReadConfig(connection)
	if err != nil {
		return nil, err
	}
	return second.Read(ctx, c, time.Now())
}

// writeFile does nothing without a path.
func writeFile(path string, write func(io.Writer) error) error {
	if path == "" {
		return nil
	}
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	return errors.Join(write(f), f.Close())
}

func show(r *report.Report, ci bool, output string, stdout, stderr io.Writer) (int, error) {
	if ci || output == "json" {
		b, err := strictjson.Encode(r)
		if err != nil {
			return noResult, err
		}
		if _, err := stdout.Write(append(b, '\n')); err != nil {
			return noResult, err
		}
	}
	if ci {
		return r.ExitCode(), r.WriteText(stderr)
	}
	if output == "text" {
		return 0, r.WriteText(stdout)
	}
	return 0, nil
}

func watchLoop(ctx context.Context, client *access.Client, take func(context.Context) (*snapshot.Snapshot, error), o report.Options, interval time.Duration, out io.Writer) (int, error) {
	first := true
	l := &watch.Loop{Interval: interval, Ledger: o.Ledger, Out: out, Changes: changes(ctx, client, interval),
		Run: func(ctx context.Context) (*snapshot.Snapshot, *report.Report, error) {
			s, err := take(ctx)
			if err != nil {
				return nil, nil, err
			}
			if side := report.SideUnread(s); first && side != "" {
				return nil, nil, fmt.Errorf("the %s side of the cluster could not be read at all", side)
			}
			first = false
			r, err := report.Build(s, o)
			return s, r, err
		}}
	if err := l.Do(ctx); err != nil {
		return noResult, err
	}
	return 0, nil
}

// changes merges the watches on the three kinds. A watch that ends is started
// again after the interval.
func changes(ctx context.Context, client *access.Client, interval time.Duration) <-chan struct{} {
	out := make(chan struct{})
	for _, kind := range []string{"Kafka", "KafkaTopic", "KafkaUser"} {
		go func() {
			for ctx.Err() == nil {
				events, err := client.WatchStrimzi(ctx, kind)
				if err == nil {
					for range events {
						select {
						case out <- struct{}{}:
						case <-ctx.Done():
							return
						}
					}
				}
				select {
				case <-ctx.Done():
				case <-time.After(interval):
				}
			}
		}()
	}
	return out
}
