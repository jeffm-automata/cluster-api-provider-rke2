package restore

import (
	"context"
	"fmt"
	"hash/fnv"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/rancher/cluster-api-provider-rke2/exp/etcdrestore/api/v1alpha1"
	"github.com/rancher/cluster-api-provider-rke2/exp/etcdrestore/internal/kube"
)

// Moving the revision forward ("pump"), RESTOREFIX.
//
// What goes wrong without it (read in the sources of Kubernetes v1.37.1; file and line in reports/RESTOREFIX.md): a
// restore sets etcd back to the snapshot's revision. A client that is not restarted (the kubelet and every pod of a
// node that was kept; after a restore in place every pod that kept running) starts its watch again at the resource
// version it had reached. The API server takes that version as given: it refuses a version that is OLDER than its
// watch cache ("too old resource version", and the client lists again), but for a version that is NEWER than the
// cluster it registers the watch and drops every event at or below that version. The client sees nothing until the
// cluster has made up what was written between the snapshot and the restore, and never sees what happened before.
//
// etcd's own remedy is to restore with "--bump-revision N --mark-compacted" (etcdutl). RKE2 does not pass these
// options to the restore it runs (k3s pkg/etcd/etcd.go, Restore) and ships no etcdutl. The controller therefore does
// with ordinary writes what the option does in the database file:
//  1. it writes to the restored cluster (small ConfigMaps in kube-system, every write is one revision) until the
//     revision is past what any client can have seen, plus a margin;
//  2. every kube-apiserver that started before that moment is restarted once. Its watch cache then begins at a
//     revision above every old version, so each watch from before the restore is answered with "too old resource
//     version" and the client lists again by itself.
//
// "What any client can have seen" is known exactly after a restore in place: the init server reads etcd's revision
// when every other server has stopped. After the loss of the control plane nobody knows it; the kubelet of a kept
// node is the witness: the controller writes until that kubelet starts a new pod, and a margin more for clients on
// the node whose last version is a little higher than the kubelet's (the API server sends every watcher its current
// version once a minute, so they are close together).
var (
	// pumpWorkers write at the same time, each to a ConfigMap of its own. etcd commits the writes that wait together
	// with one sync to disk, so the rate follows the number of writers as long as the disk is what limits it. On the
	// lab's rebuilt control plane (one or two new servers, slow disks) 96 writers made about 50 writes a second, each
	// waiting about a second for etcd (2026-12-03, run R0).
	pumpWorkers = 384
	// pumpBatch is how long one call of the reconciler writes before it stores what it reached.
	pumpBatch = 8 * time.Second
	// pumpBatchWrites limits the writes of one batch (0: no limit; the tests set it).
	pumpBatchWrites = 0
	// pumpMarginExact is added to a revision that was read on the init server when the cluster had stopped: it covers
	// entries the other servers committed and this one had not applied when they stopped.
	pumpMarginExact uint64 = 10000
	// pumpMarginGuessed is added when only the revision at "go" is known: the cluster went on writing for up to two
	// minutes after it.
	pumpMarginGuessed uint64 = 100000
	// pumpMarginObserved is written after the kubelets of the kept nodes have answered, for other clients on them.
	pumpMarginObserved uint64 = 20000
	// pumpLimit is how long the controller writes before it gives up and says so. In the lab the API server of a
	// small cluster took 85 to 110 writes a second, about twenty times what the cluster writes by itself: a snapshot
	// that is twelve hours old there needs about 40 minutes.
	pumpLimit = 120 * time.Minute
)

// pooler is implemented by a client that can keep connections open for many requests in a row.
type pooler interface {
	Pooled(conns int) (kube.Client, func())
}

func pumpName(id string, i int) string { return fmt.Sprintf("e3-restore-pump-%s-%d", id, i) }

func revisionOf(o kube.Object) uint64 {
	v, _ := strconv.ParseUint(kube.Str(o, "metadata", "resourceVersion"), 10, 64)
	return v
}

// pumpWrite makes one write and returns the revision the cluster is at after it.
func pumpWrite(ctx context.Context, c kube.Client, id string, worker int, value string) (uint64, error) {
	name := pumpName(id, worker)
	o, err := c.MergePatch(ctx, ConfigMaps, Namespace, name, "", kube.Object{"data": kube.Object{"n": value}})
	if kube.IsNotFound(err) {
		o, err = c.Create(ctx, ConfigMaps, Namespace, kube.Object{"apiVersion": "v1", "kind": "ConfigMap",
			"metadata": map[string]any{"name": name, "namespace": Namespace, "labels": map[string]any{Label: id}},
			"data":     map[string]any{"n": value}})
	}
	if err != nil {
		return 0, err
	}
	return revisionOf(o), nil
}

// pumpProbe makes one write to learn the revision of the cluster. The first one is kept as the revision the
// restored cluster started from.
func (r *Reconciler) pumpProbe(ctx context.Context, wl kube.Client, st *v1alpha1.EtcdRestoreStatus) error {
	p := st.Pump
	rev, err := pumpWrite(ctx, wl, st.ID, 0, fmt.Sprintf("probe-%d", time.Now().UnixNano()))
	if err != nil {
		return err
	}
	p.Writes++
	if p.RevisionRestored == 0 {
		p.RevisionRestored = rev
	}
	if rev > p.Revision {
		p.Revision = rev
	}
	if p.StartedAt == "" {
		p.StartedAt = r.stamp()
	}
	return nil
}

// pumpStep writes for one batch and says whether the target is reached (a target of 0 is never reached: the caller
// stops when its witness answers). What was reached is in st.Pump.
func (r *Reconciler) pumpStep(ctx context.Context, wl kube.Client, st *v1alpha1.EtcdRestoreStatus, target uint64) bool {
	p := st.Pump
	if p.StartedAt == "" {
		p.StartedAt = r.stamp()
	}
	if target != 0 && p.Revision >= target {
		return true
	}
	c := pooled(st.ID, wl)
	var rev atomic.Uint64
	rev.Store(p.Revision)
	var writes, errs, budget atomic.Int64
	budget.Store(int64(pumpBatchWrites))
	start := time.Now()
	deadline := start.Add(pumpBatch)
	var wg sync.WaitGroup
	for i := 0; i < pumpWorkers; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			failed := 0
			for n := 0; ; n++ {
				if ctx.Err() != nil || time.Now().After(deadline) || (target != 0 && rev.Load() >= target) {
					return
				}
				if pumpBatchWrites > 0 && budget.Add(-1) < 0 {
					return
				}
				v, err := pumpWrite(ctx, c, st.ID, i, fmt.Sprintf("%d-%d", start.UnixNano(), n))
				if err != nil {
					// The API of a cluster that is coming back fails now and then; a worker that only fails stops for
					// this batch.
					errs.Add(1)
					if failed++; failed > 5 {
						return
					}
					select {
					case <-ctx.Done():
					case <-time.After(200 * time.Millisecond):
					}
					continue
				}
				failed = 0
				writes.Add(1)
				for {
					cur := rev.Load()
					if v <= cur || rev.CompareAndSwap(cur, v) {
						break
					}
				}
			}
		}(i)
	}
	wg.Wait()
	p.Writes += int(writes.Load())
	p.Errors += int(errs.Load())
	p.Seconds += float64(time.Since(start).Milliseconds()) / 1000
	if v := rev.Load(); v > p.Revision {
		p.Revision = v
	}
	if p.RevisionRestored == 0 {
		p.RevisionRestored = p.Revision
	}
	return target != 0 && p.Revision >= target
}

// The connections of a restore's writes are kept from one batch to the next (a batch is 8 s; opening some hundred
// TLS connections for each would cost more than the writes), and closed when the ConfigMaps are removed.
var (
	poolMu sync.Mutex
	pools  = map[string]struct {
		c     kube.Client
		close func()
	}{}
)

func pooled(id string, wl kube.Client) kube.Client {
	pl, ok := wl.(pooler)
	if !ok {
		return wl
	}
	poolMu.Lock()
	defer poolMu.Unlock()
	if p, ok := pools[id]; ok {
		return p.c
	}
	c, closeConns := pl.Pooled(pumpWorkers)
	pools[id] = struct {
		c     kube.Client
		close func()
	}{c, closeConns}
	return c
}

func closePool(id string) {
	poolMu.Lock()
	defer poolMu.Unlock()
	if p, ok := pools[id]; ok {
		p.close()
		delete(pools, id)
	}
}

// pumpCleanup removes the ConfigMaps the writes went to and closes the connections of the writes.
func pumpCleanup(ctx context.Context, wl kube.Client, id string) {
	closePool(id)
	for i := 0; i < pumpWorkers; i++ {
		_ = wl.Delete(ctx, ConfigMaps, Namespace, pumpName(id, i))
	}
}

// pumpTimedOut says whether the controller has written for longer than its limit.
func (r *Reconciler) pumpTimedOut(p *v1alpha1.Pump) bool {
	t, err := time.Parse(time.RFC3339, p.StartedAt)
	return err == nil && r.Now().Sub(t) > pumpLimit
}

func pumpRate(p *v1alpha1.Pump) string {
	if p.Seconds < 1 || p.Writes == 0 {
		return ""
	}
	return fmt.Sprintf(", about %d writes a second", int(float64(p.Writes)/p.Seconds))
}

// pumpNote is the part of the final message that says what happened to the revision.
func pumpNote(st *v1alpha1.EtcdRestoreStatus) string {
	p := st.Pump
	switch {
	case p == nil:
		return ""
	case p.Result == "reached":
		how := fmt.Sprintf("before the restore it was %d", p.RevisionBefore)
		switch p.Mode {
		case "guessed":
			how = fmt.Sprintf("when the restore began it was %d; what it was when the servers stopped could not be read, so %d were added", p.RevisionBefore, pumpMarginGuessed)
		case "recorded":
			how = fmt.Sprintf("the controller had read revision %d from the cluster at %s, before the loss, and added a margin of %d; the kubelets of the kept nodes %s",
				p.RevisionBefore, p.SeenAt, p.Target-p.RevisionBefore, p.Witness)
		case "observed":
			how = "the controller had no reading of the lost cluster's revision that was high enough: it wrote until the kubelet of every kept node started a new pod, and a margin more"
			if p.Witness == "saw new pods at once" {
				how = fmt.Sprintf("the controller had no reading of the lost cluster's revision and the kubelets of the kept nodes saw new pods at once, so nothing told it how far ahead other clients on those nodes are; only a margin of %d was written. "+
					"If pods on a kept node do not react to changes, delete them", p.Target-p.RevisionRestored)
			}
		}
		return fmt.Sprintf("; the revision was moved from %d to %d with %d writes in %.0f s (%s) and the API servers were started after that, so clients from before the restore list again",
			p.RevisionRestored, p.Revision, p.Writes, p.Seconds, how)
	case p.Result != "":
		return fmt.Sprintf("; WARNING: the revision of the restored cluster was NOT moved past what clients had seen before the restore (%s). "+
			"Kubelets and pods that were not restarted may see no changes for as long as the cluster needs to make up what was written between the snapshot and the restore: restart them (systemctl restart rke2-agent on agent nodes, delete the pods) if they do", p.Result)
	}
	return ""
}

// pumpInPlace is the step of Restoring between "the init server serves the restored data" and "the other servers
// rejoin": the init server waits for the key "pumped" before it restarts its kube-apiserver and lets the others in.
func (r *Reconciler) pumpInPlace(ctx context.Context, er *v1alpha1.EtcdRestore, wl kube.Client, data map[string]any) time.Duration {
	st := &er.Status
	init := initServer(st).Name
	if v, _ := data["pumped"].(string); v != "" {
		st.Message = fmt.Sprintf("etcd restored on %s; it restarts its kube-apiserver, then the other servers rejoin", init)
		return 5 * time.Second
	}
	if st.Pump == nil {
		before, _ := strconv.ParseUint(fmt.Sprint(data["revBefore"]), 10, 64)
		p := &v1alpha1.Pump{Mode: "exact", RevisionBefore: before}
		margin := pumpMarginExact
		if before < st.RevisionAtGo || before == 0 {
			// The init server could not read etcd's revision at the stop: only what the controller saw at "go" is known.
			p.Mode, p.RevisionBefore, margin = "guessed", st.RevisionAtGo, pumpMarginGuessed
		}
		p.Target = p.RevisionBefore + margin
		st.Pump = p
	}
	p := st.Pump
	tell := func(v string) time.Duration {
		if _, err := wl.MergePatch(ctx, ConfigMaps, Namespace, ConfigMapName(st.ID), "", kube.Object{"data": kube.Object{"pumped": v}}); err != nil {
			st.Message = fmt.Sprintf("etcd restored on %s; telling it to go on: %v", init, err)
			return 3 * time.Second
		}
		p.DoneAt = r.stamp()
		pumpCleanup(ctx, wl, st.ID)
		return 3 * time.Second
	}
	if p.Result != "" {
		// decided in an earlier call; the init server has not been told yet
		if p.Result == "reached" {
			return tell(st.ID)
		}
		return tell("timeout")
	}
	if p.RevisionRestored == 0 {
		if err := r.pumpProbe(ctx, wl, st); err != nil {
			st.Message = fmt.Sprintf("etcd restored on %s; the first write to the restored cluster failed (%v), trying again", init, err)
			return 3 * time.Second
		}
	}
	if r.pumpStep(ctx, wl, st, p.Target) {
		p.Result = "reached"
		st.Message = fmt.Sprintf("etcd restored on %s; the revision is past what clients had seen before the restore (%d, target %d, %d writes)", init, p.Revision, p.Target, p.Writes)
		return tell(st.ID)
	}
	if r.pumpTimedOut(p) {
		p.Result = fmt.Sprintf("timeout: after %s the revision was at %d of %d", pumpLimit, p.Revision, p.Target)
		return tell("timeout")
	}
	st.Message = fmt.Sprintf("etcd restored on %s; moving the revision forward so that clients from before the restore list again: at %d, target %d (%d writes%s); the other servers wait",
		init, p.Revision, p.Target, p.Writes, pumpRate(p))
	return time.Second
}

// restartAPIServer restarts kube-apiserver on a server node and waits until the new one is ready. The kubelet starts
// the static pod's container again. A mark on the node keeps a second pod from doing it twice.
const restartAPIServer = hostPath + `
M=/var/lib/rancher/e3-restore/apiserver-restarted-$ID-$ROUND
if [ -e "$M" ]; then echo "kube-apiserver was already restarted for $ID on $(hostname)"; exit 0; fi
old=$(pgrep -x kube-apiserver | head -n 1)
[ -n "$old" ] || { echo "no kube-apiserver process on $(hostname)"; exit 1; }
mkdir -p /var/lib/rancher/e3-restore; chmod 700 /var/lib/rancher/e3-restore; : > "$M"
kill -TERM "$old"
i=0
while [ $i -lt 150 ]; do
  new=$(pgrep -x kube-apiserver | head -n 1)
  if [ -n "$new" ] && [ "$new" != "$old" ] && kubectl --kubeconfig /etc/rancher/rke2/rke2.yaml --request-timeout=5s get --raw /readyz >/dev/null 2>&1; then
    echo "kube-apiserver restarted on $(hostname)"; exit 0
  fi
  i=$((i+1)); sleep 2
done
echo "kube-apiserver did not become ready again on $(hostname) within 300 s"; exit 1
`

// apiServerStarted reads when the kube-apiserver container of a server node was started, from its mirror pod.
func apiServerStarted(ctx context.Context, wl kube.Client, node string) (time.Time, error) {
	pod, err := wl.Get(ctx, Pods, Namespace, "kube-apiserver-"+node)
	if err != nil {
		return time.Time{}, err
	}
	for _, c := range kube.Slice(pod, "status", "containerStatuses") {
		if kube.Str(c, "name") != "kube-apiserver" {
			continue
		}
		if t, err := time.Parse(time.RFC3339, kube.Str(c, "state", "running", "startedAt")); err == nil {
			return t, nil
		}
	}
	return time.Time{}, fmt.Errorf("the pod kube-apiserver-%s reports no running container", node)
}

func nodeHash(node string) string {
	h := fnv.New32a()
	_, _ = h.Write([]byte(node))
	return fmt.Sprintf("%08x", h.Sum32())
}

// restartAPIServers restarts, one at a time, kube-apiserver on every server node whose API server started before
// the revision was moved (after a rebuild: the restore machine's, and those of servers that joined meanwhile). It
// returns what it waits for ("" when nothing is left) or why it failed.
func (r *Reconciler) restartAPIServers(ctx context.Context, wl kube.Client, st *v1alpha1.EtcdRestoreStatus, nodes []kube.Object, claimed map[string]bool) (wait, failed string) {
	doneAt, err := time.Parse(time.RFC3339, st.Pump.DoneAt)
	if err != nil {
		return "", ""
	}
	var servers []string
	for _, n := range nodes {
		name := kube.Str(n, "metadata", "name")
		if kube.Str(n, "metadata", "labels", "node-role.kubernetes.io/etcd") == "true" && claimed[name] && nodeReady(n) {
			servers = append(servers, name)
		}
	}
	sort.Strings(servers)
	if st.APIServerRestarts == nil {
		st.APIServerRestarts = map[string]*v1alpha1.AgentRestart{}
	}
	// One at a time: a restart that has begun is finished before another server is looked at, also when its node is
	// not Ready for the moment (it is, during the restart: in the lab's first run two API servers were restarted at
	// the same time and the cluster's API was away for some seconds).
	var begun []string
	for s, ar := range st.APIServerRestarts {
		if ar != nil && !ar.Done {
			begun = append(begun, s)
		}
	}
	if len(begun) > 0 {
		sort.Strings(begun)
		// first in the list; the others follow in the same call once it has ended
		rest := servers[:0:0]
		for _, s := range servers {
			if s != begun[0] {
				rest = append(rest, s)
			}
		}
		servers = append([]string{begun[0]}, rest...)
	}
	for _, s := range servers {
		ar := st.APIServerRestarts[s]
		if ar != nil && ar.Done {
			continue
		}
		if ar == nil {
			started, err := apiServerStarted(ctx, wl, s)
			if err != nil {
				return fmt.Sprintf("reading when kube-apiserver started on %s: %v", s, err), ""
			}
			if started.After(doneAt) {
				// started after the revision was moved: its watch cache begins above every old version
				st.APIServerRestarts[s] = &v1alpha1.AgentRestart{Done: true}
				continue
			}
			ar = &v1alpha1.AgentRestart{Attempt: 1, Since: r.stamp()}
			st.APIServerRestarts[s] = ar
		}
		name := jobName(st.ID, fmt.Sprintf("apiserver-%s-%d", nodeHash(s), st.Pump.Round))
		job := hostJob(name, st.ID, s, restartAPIServer, map[string]string{"ID": st.ID, "ROUND": strconv.Itoa(st.Pump.Round)}, r.Image)
		job["spec"].(map[string]any)["activeDeadlineSeconds"] = 600
		if _, err := wl.Create(ctx, Jobs, Namespace, job); err != nil && !kube.IsAlreadyExists(err) {
			return fmt.Sprintf("creating the Job that restarts kube-apiserver on %s: %v", s, err), ""
		}
		finished, ok, log := jobResult(ctx, wl, name)
		switch {
		case finished && !ok:
			return "", fmt.Sprintf("kube-apiserver could not be restarted on %s: %s. Until it is restarted (delete the pod kube-apiserver-%s, or restart rke2-server there), clients from before the restore that reach this server may see no changes", s, log, s)
		case finished:
			ar.Done = true
			continue
		}
		return fmt.Sprintf("kube-apiserver is restarted on %s, so that clients from before the restore list again", s), ""
	}
	return "", ""
}
