package restore

import (
	"context"
	"crypto/tls"
	"net/http"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/rancher/cluster-api-provider-rke2/exp/etcdrestore/api/v1alpha1"
	"github.com/rancher/cluster-api-provider-rke2/exp/etcdrestore/internal/kube"
)

// TestPumpAgainstARealAPIServer runs the writes against a real kube-apiserver and says how fast they are. It is
// skipped unless E3P_PUMP_API (https://host:port), E3P_PUMP_TOKEN and E3P_PUMP_BY (how many revisions) are set; the
// server's certificate is not checked. Used for the experiment in reports/RESTOREFIX.md.
func TestPumpAgainstARealAPIServer(t *testing.T) {
	host, by := os.Getenv("E3P_PUMP_API"), os.Getenv("E3P_PUMP_BY")
	if host == "" || by == "" {
		t.Skip("E3P_PUMP_API and E3P_PUMP_BY are not set")
	}
	n, err := strconv.ParseUint(by, 10, 64)
	if err != nil {
		t.Fatal(err)
	}
	workers, batch, limit := pumpWorkers, pumpBatch, pumpBatchWrites
	pumpWorkers, pumpBatch, pumpBatchWrites = 32, 8*time.Second, 0
	if w, err := strconv.Atoi(os.Getenv("E3P_PUMP_WORKERS")); err == nil && w > 0 {
		pumpWorkers = w
	}
	defer func() { pumpWorkers, pumpBatch, pumpBatchWrites = workers, batch, limit }()
	c := &kube.REST{Host: host, Token: os.Getenv("E3P_PUMP_TOKEN"),
		HTTP: &http.Client{Timeout: 15 * time.Second, Transport: &http.Transport{TLSClientConfig: &tls.Config{InsecureSkipVerify: true}, DisableKeepAlives: true}}} //nolint:gosec // a local test server
	r := &Reconciler{Now: time.Now}
	st := &v1alpha1.EtcdRestoreStatus{ID: "exp", Pump: &v1alpha1.Pump{}}
	if err := r.pumpProbe(context.Background(), c, st); err != nil {
		t.Fatal(err)
	}
	target := st.Pump.RevisionRestored + n
	for i := 0; !r.pumpStep(context.Background(), c, st, target); i++ {
		if i > 200 {
			t.Fatalf("not reached: %+v", st.Pump)
		}
	}
	pumpCleanup(context.Background(), c, "exp")
	t.Logf("from %d to %d (target %d): %d writes, %d errors, %.1f s%s", st.Pump.RevisionRestored, st.Pump.Revision, target, st.Pump.Writes, st.Pump.Errors, st.Pump.Seconds, pumpRate(st.Pump))
}
