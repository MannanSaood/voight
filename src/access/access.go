// Package access is the only code that contacts a cluster for Verify. It has read
// operations only, and each one returns the reason for whatever it could not
// read. It never retries a refused call as someone else.
package access

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/sasl/scram"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/tools/clientcmd"

	"github.com/MannanSaood/voight/src/graph"
)

// ErrOptions means that a credential file or an option is not usable.
var ErrOptions = errors.New("bad connection options")

const callTimeout = 20 * time.Second

// KafkaConfig is the file given by --kafka-config. It holds paths to
// credentials, not the credentials themselves. A relative path starts from the
// directory of the file.
type KafkaConfig struct {
	Bootstrap    []string `json:"bootstrap"`
	CAFile       string   `json:"ca_file"`
	CertFile     string   `json:"cert_file"`
	KeyFile      string   `json:"key_file"`
	Username     string   `json:"username"`
	PasswordFile string   `json:"password_file"`
	// Listeners gives the address of a listener, by name, where the one in the
	// Kafka resource cannot be reached from here.
	Listeners map[string]string `json:"listeners"`
}

// Client reads one cluster.
type Client struct {
	namespace string
	kube      dynamic.Interface
	kafka     *kadm.Client
	addresses map[string]string
}

// New builds a client from the two credential files.
func New(namespace, kubeConfig, kafkaConfig string) (*Client, error) {
	rest, err := clientcmd.BuildConfigFromFlags("", kubeConfig)
	if err != nil {
		return nil, fmt.Errorf("%w: kube config: %w", ErrOptions, err)
	}
	rest.Timeout = 0 // a watch stays open. Each other call has its own limit
	kube, err := dynamic.NewForConfig(rest)
	if err != nil {
		return nil, fmt.Errorf("%w: kube config: %w", ErrOptions, err)
	}

	f, err := os.Open(kafkaConfig)
	if err != nil {
		return nil, fmt.Errorf("%w: kafka config: %w", ErrOptions, err)
	}
	defer f.Close()
	var c KafkaConfig
	d := json.NewDecoder(f)
	d.DisallowUnknownFields()
	if err := d.Decode(&c); err != nil {
		return nil, fmt.Errorf("%w: kafka config: %w", ErrOptions, err)
	}
	beside(kafkaConfig, &c.CAFile, &c.CertFile, &c.KeyFile, &c.PasswordFile)
	opts, err := c.options()
	if err != nil {
		return nil, err
	}
	kafka, err := kgo.NewClient(opts...)
	if err != nil {
		return nil, fmt.Errorf("%w: kafka config: %w", ErrOptions, err)
	}
	return Wrap(namespace, kube, kadm.NewClient(kafka), c.Listeners), nil
}

// Wrap builds a client from connections that already exist.
func Wrap(namespace string, kube dynamic.Interface, kafka *kadm.Client, addresses map[string]string) *Client {
	return &Client{namespace: namespace, kube: kube, kafka: kafka, addresses: addresses}
}

func (c *Client) Close() { c.kafka.Close() }

func (c KafkaConfig) options() ([]kgo.Opt, error) {
	if len(c.Bootstrap) == 0 {
		return nil, fmt.Errorf("%w: kafka config: no bootstrap address", ErrOptions)
	}
	opts := []kgo.Opt{
		kgo.SeedBrokers(c.Bootstrap...), kgo.ClientID("voight-verify"),
		kgo.RequestRetries(2), kgo.RetryTimeout(callTimeout), kgo.DialTimeout(5 * time.Second),
	}
	if c.CAFile != "" || c.CertFile != "" {
		conf := &tls.Config{MinVersion: tls.VersionTLS12}
		if c.CAFile != "" {
			pem, err := os.ReadFile(c.CAFile)
			if err != nil {
				return nil, fmt.Errorf("%w: ca_file: %w", ErrOptions, err)
			}
			conf.RootCAs = x509.NewCertPool()
			if !conf.RootCAs.AppendCertsFromPEM(pem) {
				return nil, fmt.Errorf("%w: ca_file holds no certificate", ErrOptions)
			}
		}
		if c.CertFile != "" {
			pair, err := tls.LoadX509KeyPair(c.CertFile, c.KeyFile)
			if err != nil {
				return nil, fmt.Errorf("%w: cert_file and key_file: %w", ErrOptions, err)
			}
			conf.Certificates = []tls.Certificate{pair}
		}
		opts = append(opts, kgo.DialTLSConfig(conf))
	}
	if c.Username != "" {
		password, err := os.ReadFile(c.PasswordFile)
		if err != nil {
			return nil, fmt.Errorf("%w: password_file: %w", ErrOptions, err)
		}
		opts = append(opts, kgo.SASL(scram.Auth{User: c.Username, Pass: strings.TrimSpace(string(password))}.AsSha512Mechanism()))
	}
	return opts, nil
}

// why turns a failed read into the reason for an unknown. The text of the error
// is not kept, because it can hold an address or a name from a credential.
func why(err error, what string) graph.Fact {
	reason := graph.Unreachable
	var auth *kadm.AuthError
	if apierrors.IsForbidden(err) || apierrors.IsUnauthorized(err) || errors.As(err, &auth) {
		reason = graph.Permission
	}
	for _, refused := range []error{
		kerr.TopicAuthorizationFailed, kerr.GroupAuthorizationFailed, kerr.ClusterAuthorizationFailed, kerr.SaslAuthenticationFailed,
	} {
		if errors.Is(err, refused) {
			reason = graph.Permission
		}
	}
	return unknown(reason, what)
}

func unknown(reason graph.Reason, what string) graph.Fact {
	f, err := graph.Unknown(reason, what)
	if err != nil {
		panic(err) // what is never empty
	}
	return f
}

func known(v any, source string) graph.Fact {
	f, err := graph.Known(v, source)
	if err != nil {
		panic(err) // the values here come from decoded responses
	}
	return f
}

// presentedChain connects to an address as a client would, and returns what the
// server presents. The connection does not have to be accepted, so a listener
// that asks for a client certificate can be read without one.
func presentedChain(ctx context.Context, address string) ([]*x509.Certificate, error) {
	host, _, err := net.SplitHostPort(address)
	if err != nil {
		return nil, err
	}
	var chain []*x509.Certificate
	dialer := tls.Dialer{Config: &tls.Config{
		ServerName: host,
		MinVersion: tls.VersionTLS12,
		// The chain is what we want to look at, so it is not judged here. No
		// data is sent on this connection.
		InsecureSkipVerify: true,
		VerifyConnection: func(s tls.ConnectionState) error {
			chain = s.PeerCertificates
			return nil
		},
	}}
	ctx, cancel := context.WithTimeout(ctx, callTimeout)
	defer cancel()
	conn, err := dialer.DialContext(ctx, "tcp", address)
	if err == nil {
		_ = conn.Close()
	}
	if len(chain) > 0 {
		return chain, nil
	}
	return nil, err
}
