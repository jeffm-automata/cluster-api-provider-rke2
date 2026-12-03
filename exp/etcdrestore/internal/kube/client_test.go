package kube

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type roundTripper func(*http.Request) (*http.Response, error)

func (f roundTripper) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

// Pooled must reach the same server with the same credentials, keep its connections open (the plain client opens one
// for each request) and leave the plain client as it was.
func TestPooledKeepsConnectionsOpen(t *testing.T) {
	var conns, reqs atomic.Int64
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		reqs.Add(1)
		if r.Header.Get("Authorization") != "Bearer tok" || r.Method != http.MethodPatch || r.URL.Path != "/api/v1/namespaces/kube-system/configmaps/x" {
			http.Error(w, "unexpected request", http.StatusBadRequest)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"metadata": map[string]any{"resourceVersion": "42"}})
	}))
	srv.Config.ConnState = func(_ net.Conn, s http.ConnState) {
		if s == http.StateNew {
			conns.Add(1)
		}
	}
	srv.Start()
	defer srv.Close()
	plain := &REST{Host: srv.URL, Token: "tok", HTTP: &http.Client{Timeout: 5 * time.Second, Transport: &http.Transport{DisableKeepAlives: true}}}
	c, closeConns := plain.Pooled(4)
	defer closeConns()
	pooled, ok := c.(*REST)
	if !ok || pooled == plain {
		t.Fatalf("Pooled must return a client of its own: %T", c)
	}
	pt := pooled.HTTP.Transport.(*http.Transport)
	if pt.DisableKeepAlives || pt.MaxConnsPerHost != 4 || pt.MaxIdleConnsPerHost != 4 || !plain.HTTP.Transport.(*http.Transport).DisableKeepAlives {
		t.Fatalf("pooled transport: keepalives off=%v max=%d idle=%d", pt.DisableKeepAlives, pt.MaxConnsPerHost, pt.MaxIdleConnsPerHost)
	}
	patch := func(c Client) error {
		o, err := c.MergePatch(context.Background(), Resource{Version: "v1", Plural: "configmaps"}, "kube-system", "x", "", Object{"data": Object{"n": "1"}})
		if err == nil && Str(o, "metadata", "resourceVersion") != "42" {
			t.Errorf("answer: %v", o)
		}
		return err
	}
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for n := 0; n < 25; n++ {
				if err := patch(c); err != nil {
					t.Errorf("patch: %v", err)
					return
				}
			}
		}()
	}
	wg.Wait()
	if reqs.Load() != 100 || conns.Load() > 4 {
		t.Fatalf("100 requests over at most 4 connections, got %d requests over %d connections", reqs.Load(), conns.Load())
	}
	// The plain client still opens a connection for each request
	before := conns.Load()
	for n := 0; n < 3; n++ {
		if err := patch(plain); err != nil {
			t.Fatalf("plain: %v", err)
		}
	}
	if conns.Load()-before != 3 {
		t.Fatalf("the plain client must be unchanged: %d connections for 3 requests", conns.Load()-before)
	}
	// A client whose transport is not an http.Transport is returned as it is
	odd := &REST{Host: srv.URL, HTTP: &http.Client{Transport: roundTripper(func(*http.Request) (*http.Response, error) { return nil, nil })}}
	if same, _ := odd.Pooled(4); same != Client(odd) {
		t.Fatal("a client that cannot be pooled must be returned unchanged")
	}
}

// Revision reads the cluster's resource version from a list of one object and writes nothing.
func TestRevisionReadsTheListsResourceVersion(t *testing.T) {
	var got string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got = r.Method + " " + r.URL.RequestURI()
		_, _ = w.Write([]byte(`{"kind":"ConfigMapList","metadata":{"resourceVersion":"123456789012"},"items":[{"metadata":{"name":"a","resourceVersion":"7"}}]}`))
	}))
	defer srv.Close()
	c := &REST{Host: srv.URL, HTTP: srv.Client()}
	rev, err := c.Revision(context.Background(), Resource{Version: "v1", Plural: "configmaps"}, "kube-system")
	if err != nil || rev != 123456789012 || got != "GET /api/v1/namespaces/kube-system/configmaps?limit=1" {
		t.Fatalf("revision %d, %v, request %q", rev, err, got)
	}
	bad := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte(`{"metadata":{}}`)) }))
	defer bad.Close()
	if _, err := (&REST{Host: bad.URL, HTTP: bad.Client()}).Revision(context.Background(), Resource{Version: "v1", Plural: "configmaps"}, "kube-system"); err == nil {
		t.Fatal("an answer without a resource version is an error")
	}
}
