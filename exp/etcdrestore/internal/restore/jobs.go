package restore

import (
	_ "embed"
	"fmt"
	"strings"

	"github.com/rancher/cluster-api-provider-rke2/exp/etcdrestore/api/v1alpha1"
	"github.com/rancher/cluster-api-provider-rke2/exp/etcdrestore/internal/kube"
)

//go:embed node.sh
var nodeScript string

// Namespace of everything a restore creates on the workload cluster.
const Namespace = "kube-system"

// Label of the Jobs and the ConfigMap; its value is the restore's id.
const Label = "etcdrestore.e3p.io/restore"

// DefaultImage only has to contain nsenter and a shell; it is the image the Elemental extension's snapshot Jobs use.
const DefaultImage = "registry.suse.com/bci/bci-busybox:15.7"

const hostPath = "PATH=/var/lib/rancher/rke2/bin:/opt/rke2/bin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin"

// installer runs in the host's namespaces: it writes the node script and starts it as a transient unit.
const installer = hostPath + `
set -e
D=/var/lib/rancher/e3-restore/$ID
mkdir -p "$D"; chmod 700 /var/lib/rancher/e3-restore "$D"
printf '%s\n' "$SCRIPT" > "$D/node.sh"
if systemctl is-active --quiet "e3-restore-$ID"; then echo "already armed"; exit 0; fi
systemd-run --quiet --collect --unit "e3-restore-$ID" --description "etcd restore $ID ($ROLE)" \
  --setenv=ID="$ID" --setenv=ROLE="$ROLE" --setenv=INIT_IP="$INIT_IP" --setenv=PEERS="$PEERS" \
  --setenv=SOURCE="$SOURCE" --setenv=SNAPSHOT="$SNAPSHOT" --setenv=ARM_TIMEOUT="$ARM_TIMEOUT" \
  --setenv=PEER_TIMEOUT="$PEER_TIMEOUT" --setenv=RESET_TIMEOUT="$RESET_TIMEOUT" --setenv=JOIN_TIMEOUT="$JOIN_TIMEOUT" \
  --setenv=READY_TIMEOUT="$READY_TIMEOUT" /bin/bash "$D/node.sh"
sleep 2
systemctl is-active "e3-restore-$ID"
echo "armed on $(hostname) as $ROLE"
`

// checkLocal and checkS3 change nothing: they say whether the snapshot can be read right now.
const checkLocal = hostPath + `
if [ -s "$SNAPSHOT" ]; then echo "found $SNAPSHOT ($(stat -c %s "$SNAPSHOT") bytes) on $(hostname)"; exit 0; fi
echo "snapshot file $SNAPSHOT does not exist on $(hostname) or is empty"; exit 1
`

const checkS3 = hostPath + `
out=$(timeout 90 rke2 etcd-snapshot ls --etcd-s3 2>&1); rc=$?
if [ $rc -eq 0 ] && printf '%s\n' "$out" | grep -F "s3://" | grep -qF "/$SNAPSHOT"; then echo "the bucket lists $SNAPSHOT"; exit 0; fi
if [ $rc -ne 0 ]; then
  echo "the S3 store could not be listed from $(hostname) (rke2 etcd-snapshot ls ended with $rc):"
  printf '%s\n' "$out" | grep -v 'level=warning' | tail -2
  # the command only says "see server log": the reason is what rke2-server logged for it
  id=$(printf '%s\n' "$out" | grep -o 'error ID [0-9]*' | tail -1)
  [ -n "$id" ] && journalctl -u rke2-server --since "-2min" --no-pager -o cat 2>/dev/null | grep -F "$id:" | tail -1 | sed -e 's/^time="[^"]*" //' -e 's/^level=error msg=//' | cut -c1-400
  exit 1
fi
echo "the S3 bucket has no object for snapshot $SNAPSHOT"; exit 1
`

func hostJob(name, id, node, script string, env map[string]string, image string) kube.Object {
	if image == "" {
		image = DefaultImage
	}
	envs := []any{}
	for _, k := range sortedKeys(env) {
		envs = append(envs, map[string]any{"name": k, "value": env[k]})
	}
	return kube.Object{
		"apiVersion": "batch/v1", "kind": "Job",
		"metadata": map[string]any{"name": name, "namespace": Namespace, "labels": map[string]any{Label: id}},
		"spec": map[string]any{
			"backoffLimit": 0, "ttlSecondsAfterFinished": 3600, "activeDeadlineSeconds": 240,
			"template": map[string]any{
				"metadata": map[string]any{"labels": map[string]any{Label: id}},
				"spec": map[string]any{
					"restartPolicy": "Never", "hostPID": true, "hostNetwork": true, "nodeName": node,
					"tolerations": []any{map[string]any{"operator": "Exists"}},
					"containers": []any{map[string]any{
						"name": "host", "image": image, "env": envs,
						// Short options: BusyBox knows no long ones. nsenter keeps the environment.
						"command":         []any{"nsenter", "-t", "1", "-m", "-u", "-i", "-n", "-p", "--", "/bin/sh", "-c", script},
						"securityContext": map[string]any{"privileged": true},
					}},
				},
			},
		},
	}
}

func jobName(id, what string) string { return fmt.Sprintf("e3-restore-%s-%s", id, what) }

// ConfigMapName is the ConfigMap through which controller and node units talk.
func ConfigMapName(id string) string { return "e3-restore-" + id }

func checkJob(st *v1alpha1.EtcdRestoreStatus, image string) kube.Object {
	script := checkLocal
	if st.Source == v1alpha1.SourceS3 {
		script = checkS3
	}
	return hostJob(jobName(st.ID, "check"), st.ID, initServer(st).Name, script, map[string]string{"SNAPSHOT": st.Location}, image)
}

func armJobs(st *v1alpha1.EtcdRestoreStatus, t v1alpha1.Timeouts, image string) []kube.Object {
	init := initServer(st)
	var peers []string
	for _, s := range st.Servers {
		if s.Role != "init" {
			peers = append(peers, s.IP)
		}
	}
	var out []kube.Object
	for i, s := range st.Servers {
		env := map[string]string{
			"ID": st.ID, "ROLE": s.Role, "INIT_IP": init.IP, "PEERS": strings.Join(peers, " "),
			"SOURCE": st.Source, "SNAPSHOT": st.Location, "SCRIPT": nodeScript,
			"ARM_TIMEOUT": itoa(t.Arm), "PEER_TIMEOUT": itoa(t.Peer), "RESET_TIMEOUT": itoa(t.Reset),
			"JOIN_TIMEOUT": itoa(t.Join), "READY_TIMEOUT": itoa(t.Ready),
		}
		out = append(out, hostJob(jobName(st.ID, fmt.Sprintf("arm-%d", i)), st.ID, s.Name, installer, env, image))
	}
	for i, a := range st.Agents {
		env := map[string]string{
			"ID": st.ID, "ROLE": "agent", "INIT_IP": init.IP, "PEERS": "", "SOURCE": st.Source, "SNAPSHOT": "", "SCRIPT": nodeScript,
			"ARM_TIMEOUT": itoa(t.Arm), "PEER_TIMEOUT": itoa(t.Peer), "RESET_TIMEOUT": itoa(t.Reset),
			"JOIN_TIMEOUT": itoa(t.Join), "READY_TIMEOUT": itoa(t.Ready),
		}
		out = append(out, hostJob(jobName(st.ID, fmt.Sprintf("agent-%d", i)), st.ID, a, installer, env, image))
	}
	return out
}

// Annotation on an agent's Node: the restore id when etcd is restored, "done-<id>" when the agent has restarted.
const Annotation = "etcdrestore.e3p.io/restored"

func initServer(st *v1alpha1.EtcdRestoreStatus) v1alpha1.Server {
	for _, s := range st.Servers {
		if s.Role == "init" {
			return s
		}
	}
	return v1alpha1.Server{}
}
