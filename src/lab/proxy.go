package lab

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"strings"
	"sync"
	"time"

	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
)

// Proxy stands between the operators and the API server. It hands on every
// request with the operator's own credential, unless a fault is active. It
// speaks plain HTTP on the network of the disposable cluster only.
type Proxy struct {
	URL    string
	server *http.Server

	mu       sync.Mutex
	fault    string // the type of the active fault, or empty
	affected int
	seen     int
	watches  map[int]context.CancelFunc
	next     int
}

func (l *Lab) startProxy(ctx context.Context) (*Proxy, error) {
	out, err := run(ctx, nil, "docker", "network", "inspect", "kind", "--format", "{{range .IPAM.Config}}{{.Gateway}} {{end}}")
	if err != nil {
		return nil, err
	}
	gateway := ""
	for _, g := range strings.Fields(string(out)) {
		if ip := net.ParseIP(g); ip != nil && ip.To4() != nil {
			gateway = g
		}
	}
	conf, err := clientcmd.BuildConfigFromFlags("", l.Path("admin"))
	if err != nil {
		return nil, err
	}
	target, err := url.Parse(conf.Host)
	if err != nil {
		return nil, err
	}
	// Only the server's certificate is checked with this. No credential of the
	// administrator is used.
	transport, err := rest.TransportFor(&rest.Config{Host: conf.Host, TLSClientConfig: rest.TLSClientConfig{CAData: conf.CAData}})
	if err != nil {
		return nil, err
	}
	listener, err := net.Listen("tcp", net.JoinHostPort(gateway, "0"))
	if err != nil {
		return nil, fmt.Errorf("the proxy for API faults cannot listen on the cluster's network: %w", err)
	}
	p := &Proxy{URL: "http://" + listener.Addr().String(), watches: map[int]context.CancelFunc{}}
	forward := &httputil.ReverseProxy{FlushInterval: -1, Transport: transport,
		Rewrite: func(r *httputil.ProxyRequest) {
			r.SetURL(target)
			// The operators ask for HTTP/2 without TLS, which this proxy does not speak.
			if strings.EqualFold(r.Out.Header.Get("Upgrade"), "h2c") {
				for _, h := range []string{"Upgrade", "Connection", "Http2-Settings"} {
					r.Out.Header.Del(h)
				}
			}
		},
		ModifyResponse: p.answered,
		ErrorHandler:   func(w http.ResponseWriter, _ *http.Request, _ error) { w.WriteHeader(http.StatusBadGateway) },
	}
	p.server = &http.Server{Handler: p.handler(forward), ReadHeaderTimeout: time.Minute}
	go p.server.Serve(listener)
	return p, nil
}

func (p *Proxy) close() { p.server.Close() }

// Seen is how many requests the operators have sent.
func (p *Proxy) Seen() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.seen
}

func (p *Proxy) hit() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.affected++
}

func (p *Proxy) handler(forward http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		p.mu.Lock()
		p.seen++
		fault := p.fault
		p.mu.Unlock()
		lease := strings.Contains(r.URL.Path, "/leases")
		write := r.Method == http.MethodPut || r.Method == http.MethodPatch || r.Method == http.MethodPost
		watch := r.URL.Query().Get("watch") == "true" || r.URL.Query().Get("watch") == "1"
		switch {
		case fault == "lease-expire" && lease && write:
			p.hit()
			refuse(w, http.StatusServiceUnavailable, "ServiceUnavailable", "the lease cannot be renewed")
			return
		case lease: // the other faults leave the election of a leader alone
		case fault == "api-conflict" && write:
			p.hit()
			refuse(w, http.StatusConflict, "Conflict", "the object has been modified; please apply your changes to the latest version and try again")
			return
		case fault == "api-throttle":
			p.hit()
			w.Header().Set("Retry-After", "1")
			refuse(w, http.StatusTooManyRequests, "TooManyRequests", "too many requests, please try again later")
			return
		case fault == "api-timeout" && !watch:
			p.hit()
			select {
			case <-r.Context().Done():
			case <-time.After(15 * time.Second):
				refuse(w, http.StatusGatewayTimeout, "Timeout", "the server was unable to return a response in the time allotted")
			}
			return
		case fault == "watch-drop" && watch:
			p.hit()
			refuse(w, http.StatusServiceUnavailable, "ServiceUnavailable", "the watch was dropped")
			return
		}
		if watch {
			ctx, stop := context.WithCancel(r.Context())
			defer stop()
			p.mu.Lock()
			id := p.next
			p.next++
			p.watches[id] = stop
			p.mu.Unlock()
			defer func() {
				p.mu.Lock()
				defer p.mu.Unlock()
				delete(p.watches, id)
			}()
			r = r.WithContext(ctx)
			defer func() { // a proxied answer that is cut off panics on purpose
				if x := recover(); x != nil && x != http.ErrAbortHandler {
					panic(x)
				}
			}()
		}
		forward.ServeHTTP(w, r)
	})
}

// answered counts the writes that the API server refused because of the webhook.
func (p *Proxy) answered(res *http.Response) error {
	p.mu.Lock()
	active := p.fault == "webhook-fail"
	p.mu.Unlock()
	if !active || res.StatusCode < 400 {
		return nil
	}
	b, err := io.ReadAll(res.Body)
	if err != nil {
		return err
	}
	res.Body = io.NopCloser(bytes.NewReader(b))
	res.ContentLength = int64(len(b))
	if bytes.Contains(b, []byte(webhook)) {
		p.hit()
	}
	return nil
}

func refuse(w http.ResponseWriter, code int, reason, message string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	json.NewEncoder(w).Encode(map[string]any{"kind": "Status", "apiVersion": "v1", "metadata": map[string]any{}, "status": "Failure", "reason": reason, "message": message, "code": code})
}

func (p *Proxy) begin(fault string) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.fault != "" {
		return fmt.Errorf("the API fault %s is still active", p.fault)
	}
	p.fault, p.affected = fault, 0
	if fault == "watch-drop" {
		for _, stop := range p.watches {
			stop()
			p.affected++
		}
	}
	return nil
}

func (p *Proxy) end() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.fault = ""
	return p.affected
}
