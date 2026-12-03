// Command etcd-restore-controller runs EtcdRestore objects on a Cluster API management cluster.
package main

import (
	"context"
	"flag"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/rancher/cluster-api-provider-rke2/exp/etcdrestore/internal/kube"
	"github.com/rancher/cluster-api-provider-rke2/exp/etcdrestore/internal/restore"
)

func main() {
	image := flag.String("node-image", restore.DefaultImage, "image of the Jobs on the workload cluster (needs nsenter and a shell)")
	interval := flag.Duration("interval", 5*time.Second, "how often the restore objects are listed")
	flag.Parse()
	log.SetFlags(log.LstdFlags | log.LUTC)
	mgmt, err := kube.InCluster()
	if err != nil {
		log.Fatalf("management cluster: %v", err)
	}
	r := &restore.Reconciler{
		Mgmt:     mgmt,
		Workload: func(kc []byte) (kube.Client, error) { return kube.FromKubeconfig(kc, 15*time.Second) },
		Now:      time.Now,
		Image:    *image,
		Log:      log.Printf,
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, os.Interrupt)
	defer stop()
	log.Printf("etcd-restore-controller started; node image %s", *image)
	next := map[string]time.Time{} // uid -> not before
	listErr := ""
	soon := false
	for {
		// Listed in every namespace; what the controller may read and write there is decided by RoleBindings.
		items, err := mgmt.List(ctx, restore.Restores, "", "")
		if err != nil {
			if err.Error() != listErr {
				log.Printf("listing restores: %v", err)
				listErr = err.Error()
			}
		} else {
			listErr = ""
			seen := map[string]bool{}
			soon = false
			for _, o := range items {
				uid := kube.Str(o, "metadata", "uid")
				seen[uid] = true
				if time.Now().Before(next[uid]) {
					continue
				}
				c, cancel := context.WithTimeout(ctx, 2*time.Minute)
				again, err := r.Reconcile(c, o)
				cancel()
				if err != nil {
					log.Printf("%s/%s: %v", kube.Str(o, "metadata", "namespace"), kube.Str(o, "metadata", "name"), err)
				}
				if again > 0 {
					next[uid] = time.Now().Add(again)
					// A restore that is writing to move the revision forward asks to be called again at once.
					soon = soon || again < *interval
				}
			}
			for uid := range next {
				if !seen[uid] {
					delete(next, uid)
				}
			}
		}
		select {
		case <-ctx.Done():
			log.Printf("stopping")
			return
		case <-time.After(pause(*interval, soon)):
		}
	}
}

func pause(interval time.Duration, soon bool) time.Duration {
	if soon && interval > time.Second {
		return time.Second
	}
	return interval
}
