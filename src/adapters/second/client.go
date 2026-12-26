// Package second reads the second engine, Juju, through its own API, and puts
// what it finds into the graph and the records that Strimzi uses. It only reads.
// See design/second-engine.md for each fact and the permission that it needs.
package second

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	"golang.org/x/net/websocket"
)

// Engine is the engine part of every key that this package writes.
const Engine = "juju"

var (
	// ErrConfig means that the connection file is not valid.
	ErrConfig = errors.New("bad connection file")
	// ErrAccess means that the account may do more than read.
	ErrAccess = errors.New("the account can do more than read, so it is not used")
)

// Config says how to reach one model. It holds paths and no secret.
type Config struct {
	Address      string `json:"address"` // host:port of a controller
	CAFile       string `json:"ca_file"`
	Controller   string `json:"controller"`
	Model        string `json:"model"` // owner/name
	ModelUUID    string `json:"model_uuid"`
	User         string `json:"user"`
	PasswordFile string `json:"password_file"`
}

// ReadConfig reads a connection file. The paths in it start from its directory.
func ReadConfig(path string) (Config, error) {
	var c Config
	f, err := os.Open(path)
	if err != nil {
		return c, err
	}
	defer f.Close()
	d := json.NewDecoder(f)
	d.DisallowUnknownFields()
	if err := d.Decode(&c); err != nil {
		return c, fmt.Errorf("%w: %w", ErrConfig, err)
	}
	for name, v := range map[string]string{"address": c.Address, "ca_file": c.CAFile, "controller": c.Controller, "model_uuid": c.ModelUUID, "user": c.User, "password_file": c.PasswordFile} {
		if v == "" {
			return c, fmt.Errorf("%w: %s is missing", ErrConfig, name)
		}
	}
	if owner, name, ok := strings.Cut(c.Model, "/"); !ok || owner == "" || name == "" {
		return c, fmt.Errorf("%w: model is %q, want owner/name", ErrConfig, c.Model)
	}
	for _, p := range []*string{&c.CAFile, &c.PasswordFile} {
		if !filepath.IsAbs(*p) {
			*p = filepath.Join(filepath.Dir(path), *p)
		}
	}
	return c, nil
}

// Error is a refusal by the engine.
type Error struct{ Call, Code, Message string }

func (e *Error) Error() string { return fmt.Sprintf("%s: %s (%s)", e.Call, e.Message, e.Code) }

// Refused says whether the engine did not allow a call.
func Refused(err error) bool {
	var e *Error
	return errors.As(err, &e) && (e.Code == "unauthorized access" || e.Code == "forbidden")
}

// Conn is one session, with a model or with the controller.
type Conn struct {
	ws      *websocket.Conn
	in      *json.Decoder
	next    uint64
	facades map[string]int // the newest version of each that the server has
}

type login struct {
	Discharge json.RawMessage `json:"discharge-required"`
	Bakery    json.RawMessage `json:"bakery-discharge-required"`
	User      struct {
		Controller string `json:"controller-access"`
		Model      string `json:"model-access"`
	} `json:"user-info"`
	Facades []struct {
		Name     string `json:"name"`
		Versions []int  `json:"versions"`
	} `json:"facades"`
}

// Dial opens a session with the model, or with the controller if model is false.
// An account that can do more than read is refused.
func Dial(ctx context.Context, c Config, model bool) (*Conn, error) {
	pem, err := os.ReadFile(c.CAFile)
	if err != nil {
		return nil, err
	}
	password, err := os.ReadFile(c.PasswordFile)
	if err != nil {
		return nil, err
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(pem) {
		return nil, fmt.Errorf("%w: %s holds no certificate", ErrConfig, c.CAFile)
	}
	u := &url.URL{Scheme: "wss", Host: c.Address, Path: "/api"}
	if model {
		u.Path = "/model/" + c.ModelUUID + "/api"
	}
	ws, err := (&websocket.Config{Location: u, Origin: &url.URL{Scheme: "https", Host: c.Address}, Version: websocket.ProtocolVersionHybi13,
		// The controller's certificate always carries this name. Its addresses can change.
		TlsConfig: &tls.Config{RootCAs: roots, ServerName: "juju-apiserver", MinVersion: tls.VersionTLS12}}).DialContext(ctx)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", c.Address, err)
	}
	conn := &Conn{ws: ws, in: json.NewDecoder(ws), facades: map[string]int{"Admin": 3}}
	var l login
	err = conn.Call(ctx, "Admin", "Login", map[string]any{"auth-tag": "user-" + c.User, "credentials": strings.TrimSpace(string(password)), "nonce": "", "macaroons": []any{}, "user-data": "", "client-version": "4.1.0"}, &l)
	switch {
	case err != nil:
	case len(l.Discharge) > 0 || len(l.Bakery) > 0:
		err = &Error{"Admin.Login", "unauthorized access", "the controller asks for another way to log in than a password"}
	case l.User.Controller == "superuser" || model && l.User.Model != "read":
		err = fmt.Errorf("%w: controller access %q, model access %q", ErrAccess, l.User.Controller, l.User.Model)
	}
	if err != nil {
		conn.Close()
		return nil, err
	}
	for _, f := range l.Facades {
		for _, v := range f.Versions {
			conn.facades[f.Name] = max(conn.facades[f.Name], v)
		}
	}
	return conn, nil
}

func (c *Conn) Close() error { return c.ws.Close() }

// Call makes one call and waits for its answer.
func (c *Conn) Call(ctx context.Context, facade, method string, args, into any) error {
	call := facade + "." + method
	version, ok := c.facades[facade]
	if !ok {
		return &Error{call, "not implemented", "the server does not have this facade here"}
	}
	end, ok := ctx.Deadline()
	if !ok {
		end = time.Now().Add(time.Minute)
	}
	if err := c.ws.SetDeadline(end); err != nil {
		return err
	}
	c.next++
	if err := websocket.JSON.Send(c.ws, map[string]any{"request-id": c.next, "type": facade, "version": version, "request": method, "params": args}); err != nil {
		return fmt.Errorf("%s: %w", call, err)
	}
	var out struct {
		ID       uint64          `json:"request-id"`
		Error    string          `json:"error"`
		Code     string          `json:"error-code"`
		Response json.RawMessage `json:"response"`
	}
	if err := c.in.Decode(&out); err != nil {
		return fmt.Errorf("%s: %w", call, err)
	}
	switch {
	case out.ID != c.next:
		return fmt.Errorf("%s: answer %d to request %d", call, out.ID, c.next)
	case out.Error != "":
		return &Error{call, out.Code, out.Error}
	case into == nil || len(out.Response) == 0:
		return nil
	}
	if err := json.Unmarshal(out.Response, into); err != nil {
		return fmt.Errorf("%s: %w", call, err)
	}
	return nil
}
