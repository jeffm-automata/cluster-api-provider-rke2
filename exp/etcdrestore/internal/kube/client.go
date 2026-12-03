// Package kube is a small Kubernetes REST client on the standard library: enough for a controller that reads and
// writes a handful of objects as unstructured JSON on two clusters. In CAPRKE2 itself this would be controller-runtime's
// client; the restore logic only sees the Client interface.
package kube

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"

	"sigs.k8s.io/yaml"
)

// Object is an unstructured Kubernetes object.
type Object = map[string]any

// Resource names a REST collection, for example {Group: "batch", Version: "v1", Plural: "jobs"}.
type Resource struct{ Group, Version, Plural string }

// Client is what the restore logic needs from a cluster.
type Client interface {
	Get(ctx context.Context, r Resource, namespace, name string) (Object, error)
	List(ctx context.Context, r Resource, namespace, labelSelector string) ([]Object, error)
	Create(ctx context.Context, r Resource, namespace string, obj Object) (Object, error)
	// MergePatch applies a JSON merge patch; subresource may be "" or "status".
	MergePatch(ctx context.Context, r Resource, namespace, name, subresource string, patch Object) (Object, error)
	Delete(ctx context.Context, r Resource, namespace, name string) error
	// PodLog returns the last lines of a pod's log.
	PodLog(ctx context.Context, namespace, name string, tailLines int) (string, error)
}

// StatusError is an answer of the API server that is not 2xx.
type StatusError struct {
	Code    int
	Message string
}

func (e *StatusError) Error() string { return fmt.Sprintf("%d: %s", e.Code, e.Message) }

// IsNotFound says whether err is a 404 of the API server.
func IsNotFound(err error) bool {
	var s *StatusError
	return errors.As(err, &s) && s.Code == http.StatusNotFound
}

// IsAlreadyExists says whether err is a 409 "already exists".
func IsAlreadyExists(err error) bool {
	var s *StatusError
	return errors.As(err, &s) && s.Code == http.StatusConflict
}

// REST implements Client against one API server.
type REST struct {
	Host   string // https://host:port
	Token  string
	HTTP   *http.Client
	Reload func() string // returns a fresh token (in-cluster tokens rotate); may be nil
}

// InCluster builds a client from the pod's service account.
func InCluster() (*REST, error) {
	const dir = "/var/run/secrets/kubernetes.io/serviceaccount/"
	host, port := os.Getenv("KUBERNETES_SERVICE_HOST"), os.Getenv("KUBERNETES_SERVICE_PORT")
	if host == "" {
		return nil, errors.New("not running in a pod: KUBERNETES_SERVICE_HOST is not set")
	}
	ca, err := os.ReadFile(dir + "ca.crt")
	if err != nil {
		return nil, err
	}
	pool := x509.NewCertPool()
	pool.AppendCertsFromPEM(ca)
	read := func() string { b, _ := os.ReadFile(dir + "token"); return strings.TrimSpace(string(b)) }
	return &REST{
		Host:   "https://" + host + ":" + port,
		Reload: read,
		HTTP:   &http.Client{Timeout: 30 * time.Second, Transport: &http.Transport{TLSClientConfig: &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12}}},
	}, nil
}

type kubeconfig struct {
	Clusters []struct {
		Cluster struct {
			Server string `json:"server"`
			CAData string `json:"certificate-authority-data"`
		} `json:"cluster"`
	} `json:"clusters"`
	Users []struct {
		User struct {
			CertData string `json:"client-certificate-data"`
			KeyData  string `json:"client-key-data"`
			Token    string `json:"token"`
		} `json:"user"`
	} `json:"users"`
}

// FromKubeconfig builds a client from kubeconfig bytes (first cluster, first user), as Cluster API stores them in the
// Secret <cluster>-kubeconfig.
func FromKubeconfig(data []byte, timeout time.Duration) (*REST, error) {
	var kc kubeconfig
	if err := yaml.Unmarshal(data, &kc); err != nil {
		return nil, fmt.Errorf("kubeconfig: %w", err)
	}
	if len(kc.Clusters) == 0 || len(kc.Users) == 0 || kc.Clusters[0].Cluster.Server == "" {
		return nil, errors.New("kubeconfig: no cluster or no user")
	}
	c, u := kc.Clusters[0].Cluster, kc.Users[0].User
	tc := &tls.Config{MinVersion: tls.VersionTLS12}
	if c.CAData != "" {
		ca, err := base64.StdEncoding.DecodeString(c.CAData)
		if err != nil {
			return nil, fmt.Errorf("kubeconfig: certificate-authority-data: %w", err)
		}
		tc.RootCAs = x509.NewCertPool()
		tc.RootCAs.AppendCertsFromPEM(ca)
	}
	if u.CertData != "" {
		crt, err1 := base64.StdEncoding.DecodeString(u.CertData)
		key, err2 := base64.StdEncoding.DecodeString(u.KeyData)
		if err1 != nil || err2 != nil {
			return nil, errors.New("kubeconfig: client certificate data is not base64")
		}
		pair, err := tls.X509KeyPair(crt, key)
		if err != nil {
			return nil, fmt.Errorf("kubeconfig: client certificate: %w", err)
		}
		tc.Certificates = []tls.Certificate{pair}
	}
	return &REST{
		Host:  strings.TrimRight(c.Server, "/"),
		Token: u.Token,
		HTTP:  &http.Client{Timeout: timeout, Transport: &http.Transport{TLSClientConfig: tc, DisableKeepAlives: true}},
	}, nil
}

// Pooled returns a client for the same API server that keeps up to conns connections open, for many small requests
// in a row (the restore's writes that move the revision forward), and a function that closes them. The client of
// FromKubeconfig itself opens a connection per request.
func (c *REST) Pooled(conns int) (Client, func()) {
	t, ok := c.HTTP.Transport.(*http.Transport)
	if !ok || conns < 1 {
		return c, func() {}
	}
	t2 := t.Clone()
	t2.DisableKeepAlives = false
	t2.MaxIdleConns, t2.MaxIdleConnsPerHost, t2.MaxConnsPerHost = conns, conns, conns
	t2.IdleConnTimeout = 90 * time.Second
	cp := *c
	cp.HTTP = &http.Client{Timeout: c.HTTP.Timeout, Transport: t2}
	return &cp, t2.CloseIdleConnections
}

func (c *REST) path(r Resource, namespace, name, sub string) string {
	p := "/api/" + r.Version
	if r.Group != "" {
		p = "/apis/" + r.Group + "/" + r.Version
	}
	if namespace != "" {
		p += "/namespaces/" + namespace
	}
	p += "/" + r.Plural
	if name != "" {
		p += "/" + name
	}
	if sub != "" {
		p += "/" + sub
	}
	return p
}

func (c *REST) do(ctx context.Context, method, path, contentType string, body any) ([]byte, error) {
	var rd io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return nil, err
		}
		rd = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.Host+path, rd)
	if err != nil {
		return nil, err
	}
	tok := c.Token
	if c.Reload != nil {
		tok = c.Reload()
	}
	if tok != "" {
		req.Header.Set("Authorization", "Bearer "+tok)
	}
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	req.Header.Set("Accept", "application/json")
	resp, err := c.HTTP.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	out, err := io.ReadAll(io.LimitReader(resp.Body, 32<<20))
	if err != nil {
		return nil, err
	}
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		var st struct {
			Message string `json:"message"`
		}
		_ = json.Unmarshal(out, &st)
		if st.Message == "" {
			st.Message = strings.TrimSpace(string(out))
			if len(st.Message) > 300 {
				st.Message = st.Message[:300]
			}
		}
		return nil, &StatusError{Code: resp.StatusCode, Message: st.Message}
	}
	return out, nil
}

func decode(b []byte) (Object, error) {
	var o Object
	if err := json.Unmarshal(b, &o); err != nil {
		return nil, err
	}
	return o, nil
}

// Get implements Client.
func (c *REST) Get(ctx context.Context, r Resource, namespace, name string) (Object, error) {
	b, err := c.do(ctx, http.MethodGet, c.path(r, namespace, name, ""), "", nil)
	if err != nil {
		return nil, err
	}
	return decode(b)
}

// List implements Client.
func (c *REST) List(ctx context.Context, r Resource, namespace, labelSelector string) ([]Object, error) {
	p := c.path(r, namespace, "", "")
	if labelSelector != "" {
		p += "?labelSelector=" + url.QueryEscape(labelSelector)
	}
	b, err := c.do(ctx, http.MethodGet, p, "", nil)
	if err != nil {
		return nil, err
	}
	var l struct {
		Items []Object `json:"items"`
	}
	if err := json.Unmarshal(b, &l); err != nil {
		return nil, err
	}
	return l.Items, nil
}

// Revision returns the resource version the cluster is at (a consistent list of one object of r in namespace; the
// answer's own resource version is etcd's revision). Nothing is written.
func (c *REST) Revision(ctx context.Context, r Resource, namespace string) (uint64, error) {
	b, err := c.do(ctx, http.MethodGet, c.path(r, namespace, "", "")+"?limit=1", "", nil)
	if err != nil {
		return 0, err
	}
	var l struct {
		Metadata struct {
			ResourceVersion string `json:"resourceVersion"`
		} `json:"metadata"`
	}
	if err := json.Unmarshal(b, &l); err != nil {
		return 0, err
	}
	return strconv.ParseUint(l.Metadata.ResourceVersion, 10, 64)
}

// Create implements Client.
func (c *REST) Create(ctx context.Context, r Resource, namespace string, obj Object) (Object, error) {
	b, err := c.do(ctx, http.MethodPost, c.path(r, namespace, "", ""), "application/json", obj)
	if err != nil {
		return nil, err
	}
	return decode(b)
}

// MergePatch implements Client.
func (c *REST) MergePatch(ctx context.Context, r Resource, namespace, name, subresource string, patch Object) (Object, error) {
	b, err := c.do(ctx, http.MethodPatch, c.path(r, namespace, name, subresource), "application/merge-patch+json", patch)
	if err != nil {
		return nil, err
	}
	return decode(b)
}

// Delete implements Client. A missing object is not an error.
func (c *REST) Delete(ctx context.Context, r Resource, namespace, name string) error {
	_, err := c.do(ctx, http.MethodDelete, c.path(r, namespace, name, ""), "application/json", Object{"propagationPolicy": "Background"})
	if IsNotFound(err) {
		return nil
	}
	return err
}

// PodLog implements Client.
func (c *REST) PodLog(ctx context.Context, namespace, name string, tailLines int) (string, error) {
	b, err := c.do(ctx, http.MethodGet, fmt.Sprintf("/api/v1/namespaces/%s/pods/%s/log?tailLines=%d", namespace, name, tailLines), "", nil)
	return string(b), err
}

// Str reads a nested string; "" when the path is missing.
func Str(o Object, path ...string) string {
	v, _ := Nested(o, path...).(string)
	return v
}

// Nested reads a nested value; nil when the path is missing.
func Nested(o Object, path ...string) any {
	var cur any = o
	for _, p := range path {
		m, ok := cur.(map[string]any)
		if !ok {
			return nil
		}
		cur = m[p]
	}
	return cur
}

// Slice reads a nested list of objects.
func Slice(o Object, path ...string) []Object {
	l, _ := Nested(o, path...).([]any)
	out := make([]Object, 0, len(l))
	for _, i := range l {
		if m, ok := i.(map[string]any); ok {
			out = append(out, m)
		}
	}
	return out
}
