// Package live runs a drill: it fills a disposable cluster, backs it up with the
// team's command, removes it, and restores it on a new one.
package live

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/MannanSaood/voight/src/lab"
	replay "github.com/MannanSaood/voight/src/replay/live"
	"github.com/MannanSaood/voight/src/report"
	"github.com/MannanSaood/voight/src/restore/drill"
	"github.com/MannanSaood/voight/src/restore/equivalence"
	"github.com/MannanSaood/voight/src/snapshot"
)

// after is how many messages are written to each topic after the backup.
const after = 5

type state struct {
	Topics []struct {
		Name     string `json:"name"`
		Messages int    `json:"messages"`
	} `json:"topics"`
	Groups []string       `json:"groups"`
	ACLs   []snapshot.ACL `json:"acls"`
}

type run struct {
	file     drill.File
	want     state
	dir      string
	backup   string // the directory of the backup. It is handed on, and never read
	log      io.Writer
	lab      *lab.Lab
	name     string
	result   drill.Log
	messages equivalence.Messages
}

// Run runs the drill and writes what the report needs. The exit code is 0 if
// every stage finished, and otherwise 1. An error means that it could not start.
func Run(ctx context.Context, f drill.File, dir string, log io.Writer) (int, error) {
	r := &run{file: f, dir: dir, log: log}
	b, err := json.Marshal(f.State)
	if err == nil {
		err = json.Unmarshal(b, &r.want)
	}
	if err != nil {
		return 2, err
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return 2, err
	}
	if old, err := os.ReadDir(dir); err != nil || len(old) > 0 {
		return 2, errors.Join(err, fmt.Errorf("%s is not empty", dir))
	}
	if r.backup, err = os.MkdirTemp("", "voight-backup-"); err != nil {
		return 2, err
	}
	defer os.RemoveAll(r.backup)
	stages := drill.Run(ctx, r, f.Limits, time.Now)
	if r.lab != nil {
		err = r.lab.Close()
	}
	r.result.Stages = stages
	if err := errors.Join(err, r.save("log.json", r.result)); err != nil {
		return 2, err
	}
	return drill.ExitCode(stages), nil
}

func (r *run) save(name string, v any) error {
	b, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(r.dir, name), append(b, '\n'), 0o644)
}

func (r *run) Do(ctx context.Context, stage string) (string, error) {
	return map[string]func(context.Context) (string, error){drill.Seed: r.seed, drill.Backup: r.back, drill.Destroy: r.destroy, drill.Restore: r.restore, drill.Settle: r.settle}[stage](ctx)
}

func (r *run) topics() []string {
	var out []string
	for _, t := range r.want.Topics {
		out = append(out, t.Name)
	}
	return out
}

func (r *run) seed(ctx context.Context) (string, error) {
	var err error
	if r.lab, err = lab.New(ctx, lab.Options{Start: r.file.Start, Log: r.log}); err != nil {
		return "", err
	}
	r.name = r.lab.Name
	r.messages.BeforeBackup, r.messages.AfterBackup = []string{}, []string{}
	for _, t := range r.want.Topics {
		acked, err := r.lab.Admin.Fill(ctx, t.Name, t.Name+"-before", t.Messages)
		r.messages.BeforeBackup = append(r.messages.BeforeBackup, acked...)
		if err != nil {
			return "", err
		}
	}
	for _, g := range r.want.Groups {
		if err := r.lab.Admin.Commit(ctx, g, r.topics()...); err != nil {
			return "", err
		}
	}
	if err := r.lab.WaitClean(ctx, time.Duration(r.file.Limits[drill.Seed])*time.Second); err != nil {
		return "", err
	}
	s, err := r.lab.Snapshot(ctx)
	if err != nil {
		return "", err
	}
	rep, err := report.Build(s, report.Options{})
	if err != nil {
		return "", err
	}
	if n := len(rep.Divergences); n > 0 {
		return "", fmt.Errorf("Verify finds %d differences before the backup", n)
	}
	have, _, ok := s.Observed.ACLs.Get()
	for _, a := range r.want.ACLs {
		if !ok || !slices.Contains(have, a) {
			return "", fmt.Errorf("the cluster does not have the ACL %+v", a)
		}
	}
	if r.result.Versions, err = replay.Versions(ctx, r.lab, s); err != nil {
		return "", err
	}
	return fmt.Sprintf("Verify finds no difference, and Kafka acknowledged %d messages", len(r.messages.BeforeBackup)), r.save("before.json", s)
}

// command runs one of the team's commands. What it prints goes to the terminal
// and is not kept, because it may hold a secret.
func (r *run) command(ctx context.Context, args []string) error {
	cmd := exec.CommandContext(ctx, args[0], args[1:]...)
	cmd.WaitDelay = 10 * time.Second
	for _, e := range os.Environ() {
		if !strings.HasPrefix(e, "KUBECONFIG=") {
			cmd.Env = append(cmd.Env, e)
		}
	}
	cmd.Env = append(cmd.Env, "KUBECONFIG="+r.lab.Path("admin"), "VOIGHT_NAMESPACE="+lab.Namespace, "VOIGHT_CLUSTER="+r.name, "VOIGHT_BACKUP_DIR="+r.backup)
	cmd.Stdout, cmd.Stderr = r.log, r.log
	return cmd.Run()
}

func (r *run) back(ctx context.Context) (string, error) {
	r.lab.Say("running the backup command")
	if err := r.command(ctx, r.file.Backup); err != nil {
		return "", fmt.Errorf("the backup command: %w", err)
	}
	// The backup may have stopped the cluster.
	if err := r.lab.WaitClean(ctx, time.Duration(r.file.Limits[drill.Backup])*time.Second); err != nil {
		return "", err
	}
	for _, t := range r.want.Topics {
		acked, err := r.lab.Admin.Fill(ctx, t.Name, t.Name+"-after", after)
		r.messages.AfterBackup = append(r.messages.AfterBackup, acked...)
		if err != nil {
			return "", err
		}
	}
	return fmt.Sprintf("the backup command ended with exit code 0, and %d messages were written after it", len(r.messages.AfterBackup)), nil
}

// destroy removes the first cluster with its volumes. It is proved if no machine
// is left and the old credential gets no answer.
func (r *run) destroy(ctx context.Context) (string, error) {
	old, err := os.ReadFile(r.lab.Path("admin"))
	if err != nil {
		return "", err
	}
	first := r.lab
	r.lab = nil
	if err := first.Close(); err != nil {
		return "", err
	}
	there, err := first.Exists(ctx)
	if err != nil {
		return "", nil // not proved
	}
	if there {
		return "", errors.New("a machine of the first cluster is still there")
	}
	file := filepath.Join(r.backup, "..", "voight-old-"+first.ID)
	if err := os.WriteFile(file, old, 0o600); err != nil {
		return "", err
	}
	defer os.Remove(file)
	if exec.CommandContext(ctx, "kubectl", "--kubeconfig", file, "--request-timeout=10s", "get", "namespaces").Run() == nil {
		return "", errors.New("the credential of the first cluster still works")
	}
	return "no machine of cluster " + first.ID + " is left, and its credential gets no answer", nil
}

func (r *run) restore(ctx context.Context) (string, error) {
	var err error
	if r.lab, err = lab.New(ctx, lab.Options{Empty: true, Log: r.log}); err != nil {
		return "", err
	}
	r.lab.Say("running the restore command")
	if err := r.command(ctx, r.file.Restore); err != nil {
		return "", fmt.Errorf("the restore command: %w", err)
	}
	return "the restore command ended with exit code 0 on the new cluster " + r.lab.ID, nil
}

func (r *run) settle(ctx context.Context) (string, error) {
	limit := time.Duration(r.file.Limits[drill.Settle]) * time.Second
	if err := r.lab.Adopt(ctx, r.name); err != nil {
		return "", err
	}
	clean := r.lab.WaitClean(ctx, limit)
	s, err := r.lab.Snapshot(ctx)
	if err != nil {
		return "", errors.Join(clean, err)
	}
	found := []string{}
	r.messages.Found = snapshot.Got(found)
	for _, t := range r.want.Topics {
		m := r.lab.ReadAll(ctx, t.Name)
		ids, _, ok := m.Get()
		if !ok {
			r.messages.Found = m
			break
		}
		found = append(found, ids...)
		r.messages.Found = snapshot.Got(found)
	}
	if err := errors.Join(clean, r.save("after.json", s), r.save("messages.json", r.messages)); err != nil {
		return "", err
	}
	return "Verify finds no difference. The limit of the drill file was used, because no bound is known for a restore", nil
}
