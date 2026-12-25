package lab

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"time"
)

// k3s keeps its data here, and nowhere else.
const k3sData = "/var/lib/rancher/k3s"

// startK3s runs Kubernetes on this machine itself. It changes the network rules
// of the machine and leaves containers behind, so it only runs in CI, where the
// machine is thrown away. It never touches a k3s that is there already.
func (l *Lab) startK3s(ctx context.Context) error {
	if os.Getenv("CI") != "true" {
		return errors.New("k3s changes the machine it runs on, so the lab uses it only in CI")
	}
	if _, err := os.Stat(k3sData); !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("%s exists, so this machine may have a cluster already: %w", k3sData, ErrForeign)
	}
	path, err := exec.LookPath("k3s") // sudo has a path of its own
	if err != nil {
		return err
	}
	out, err := os.Create(l.Path("k3s.log"))
	if err != nil {
		return err
	}
	defer out.Close()
	// With these two, the cluster has more machines than this one. They join it
	// themselves, see .github/workflows/mesh.yml.
	machines := 1
	if n, err := strconv.Atoi(os.Getenv("VOIGHT_K3S_MACHINES")); err == nil {
		machines = n
	}
	more := strings.Fields(os.Getenv("VOIGHT_K3S_ARGS"))
	cmd := exec.Command("sudo", append([]string{path, "server", "--write-kubeconfig", l.Path("admin"), "--write-kubeconfig-mode", "644", "--disable", "traefik,servicelb,metrics-server"}, more...)...)
	cmd.Stdout, cmd.Stderr = out, out
	if err := cmd.Start(); err != nil {
		return err
	}
	l.k3s = cmd
	for end := time.Now().Add(5 * time.Minute); ; time.Sleep(3 * time.Second) {
		_, err := run(ctx, nil, "kubectl", "--kubeconfig", l.Path("admin"), "wait", "node", "--all", "--for=condition=Ready", "--timeout=10s")
		if err == nil {
			var names []byte
			names, err = run(ctx, nil, "kubectl", "--kubeconfig", l.Path("admin"), "get", "nodes", "-o", "name")
			n := len(strings.Fields(string(names)))
			if err == nil && n >= machines {
				l.Say(fmt.Sprintf("k3s runs on %d machines", n))
				return nil
			}
			err = errors.Join(err, fmt.Errorf("%d of %d machines are there", n, machines))
		}
		if ctx.Err() != nil || time.Now().After(end) {
			log, _ := os.ReadFile(l.Path("k3s.log"))
			return fmt.Errorf("k3s did not start: %w: %s", err, log[max(0, len(log)-2000):])
		}
	}
}

func (l *Lab) stopK3s() {
	exec.Command("sudo", "kill", strconv.Itoa(l.k3s.Process.Pid)).Run()
	done := make(chan struct{})
	go func() { l.k3s.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(30 * time.Second):
	}
	l.Say("k3s stopped, and its containers are left to the machine")
}
