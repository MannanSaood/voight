package access

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/MannanSaood/voight/src/snapshot"
)

// Source says where a snapshot comes from: a saved file, or a cluster.
type Source struct {
	From        string `json:"-"`
	Namespace   string `json:"namespace"`
	Cluster     string `json:"cluster"`
	KubeConfig  string `json:"kube_config"`
	KafkaConfig string `json:"kafka_config"`
	// Ledger is the file that remembers how long a difference has been open.
	Ledger string `json:"ledger"`
}

// SourceFile is the file that "voight setup" makes.
const SourceFile = ".voight/config.json"

// ReadSource reads such a file. The paths in it are relative to its directory.
func ReadSource(file string) (Source, error) {
	var s Source
	b, err := os.ReadFile(file)
	if err != nil {
		return s, err
	}
	if err := json.Unmarshal(b, &s); err != nil {
		return s, fmt.Errorf("%w: %s: %w", ErrOptions, file, err)
	}
	beside(file, &s.KubeConfig, &s.KafkaConfig, &s.Ledger)
	return s, nil
}

// beside makes relative paths relative to the directory of a file.
func beside(file string, paths ...*string) {
	for _, p := range paths {
		if *p != "" && !filepath.IsAbs(*p) {
			*p = filepath.Join(filepath.Dir(file), *p)
		}
	}
}

// Take reads the snapshot.
func (s Source) Take(ctx context.Context) (*snapshot.Snapshot, error) {
	if s.From != "" {
		f, err := os.Open(s.From)
		if err != nil {
			return nil, err
		}
		defer f.Close()
		return snapshot.Read(f)
	}
	client, err := New(s.Namespace, s.KubeConfig, s.KafkaConfig)
	if err != nil {
		return nil, err
	}
	defer client.Close()
	return client.Collect(ctx, s.Cluster, time.Now()), nil
}
