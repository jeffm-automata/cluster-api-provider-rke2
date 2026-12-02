/*
Copyright 2022 SUSE.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package cloudinit

import (
	"fmt"
	"regexp"
	"strings"
	"time"

	bootstrapv1 "github.com/rancher/cluster-api-provider-rke2/bootstrap/api/v1beta2"
	"github.com/rancher/cluster-api-provider-rke2/pkg/secret"
)

//nolint:lll
const (
	controlPlaneCloudInit = `{{.Header}}
{{template "files" .WriteFiles}}
{{template "ntp" .NTPServers}}
{{template "arbitrary" .AdditionalArbitraryData}}

runcmd:
{{- template "commands" .PreRKE2Commands }}
{{- if .AirGappedChecksum }}
  - [[ $(sha256sum /opt/rke2-artifacts/sha256sum*.txt | awk '{print $1}') == {{ .AirGappedChecksum }} ]] || exit 1{{ end }}
  - {{ if .AirGapped }}INSTALL_RKE2_ARTIFACT_PATH=/opt/rke2-artifacts sh /opt/install.sh{{ else }}'curl -sfL https://get.rke2.io | INSTALL_RKE2_VERSION=%[1]s sh -s - server'{{ end }} 
{{- if .CISEnabled }}
  - '/opt/rke2-cis-script.sh'{{ end }}
  - 'systemctl mask rke2-agent.service || true'
  - 'systemctl enable rke2-server.service'
{{- if .EtcdRestoreCommand }}
  - {{printf "%%q" .EtcdRestoreCommand}}
{{- else }}
  - 'systemctl start rke2-server.service'
{{- end }}
  - 'mkdir -p /run/cluster-api'
  - '{{ .SentinelFileCommand }}'
{{- template "commands" .PostRKE2Commands }}
{{ .AdditionalCloudInit -}}
`

	// EtcdRestoreScriptPath is where the restore script is written on the first machine of a restored control plane.
	EtcdRestoreScriptPath = "/opt/rke2-etcd-restore.sh"

	// etcdRestoreScript restores etcd from a snapshot in the S3 store before rke2-server starts for the first time.
	// Arguments: request id, snapshot name, data directory, and the time (seconds since the epoch, 0 for none) after
	// which nothing is restored any more: bootstrap data outlives the restore, and a machine that is started again
	// from it later must not restore the old snapshot again.
	//
	// A server that started without the restored data would found a new, empty cluster under the identity of the
	// lost one. So rke2-server is started by this script only, after a restore that succeeded, and from the moment
	// the script begins until then a drop-in of the unit refuses every start (also the one of a reboot). The
	// drop-in is used, not "systemctl mask": a unit whose file is in /etc/systemd/system cannot be masked.
	//
	// The reset runs as a transient systemd unit so that the rke2 binary is started as rke2-server.service starts
	// it (same SELinux transition, same environment files). On success the script leaves a manifest with a
	// ConfigMap that tells the control plane provider which request was restored.
	etcdRestoreScript = `#!/bin/sh
ID="$1"; SNAPSHOT="$2"; DATA="${3:-/var/lib/rancher/rke2}"; NOT_AFTER="${4:-0}"
UNITS="${RKE2_ETCD_RESTORE_UNIT_DIR:-/etc/systemd/system}"
PENDING="$DATA/etcd-restore.pending"; BLOCK="$UNITS/rke2-server.service.d/00-etcd-restore.conf"
log() { echo "rke2-etcd-restore: $*"; }
fail() {
  log "FAILED: $*" >&2
  echo "$*" > "$DATA/etcd-restore.failed" 2>/dev/null
  systemctl disable rke2-server.service >/dev/null 2>&1
  exit 1
}
[ -n "$ID" ] && [ -n "$SNAPSHOT" ] || { log "usage: $0 <request id> <snapshot name> [data dir] [not after]" >&2; exit 1; }
if [ -d "$DATA/server/db/etcd" ] && [ ! -e "$PENDING" ]; then
  log "etcd data exists in $DATA/server/db/etcd; nothing is restored"
  systemctl start rke2-server.service; exit $?
fi
mkdir -p "$DATA" "$UNITS/rke2-server.service.d" && : > "$PENDING" \
  && printf '[Unit]\nAssertPathExists=!%s\n' "$PENDING" > "$BLOCK" && systemctl daemon-reload \
  || { log "FAILED: cannot keep rke2-server from starting ($BLOCK); nothing is restored and rke2-server is not started" >&2; systemctl disable rke2-server.service >/dev/null 2>&1; exit 1; }
case "$NOT_AFTER" in *[!0-9]*|"") fail "the time limit $NOT_AFTER of the restore request is not a number";; esac
if [ "$NOT_AFTER" -gt 0 ] && [ "$(date +%s)" -gt "$NOT_AFTER" ]; then
  fail "restore request $ID expired at $(date -u -d "@$NOT_AFTER" +%Y-%m-%dT%H:%M:%SZ 2>/dev/null || echo "$NOT_AFTER"): this machine was started again from old bootstrap data. Nothing is restored and rke2-server does not start; delete the machine"
fi
RKE2=$(systemctl show -p ExecStart --value rke2-server.service 2>/dev/null | sed -n 's/.*path=\([^ ;]*\).*/\1/p' | head -n 1)
[ -x "$RKE2" ] || RKE2=$(PATH="$PATH:/usr/local/bin:/opt/rke2/bin:$DATA/bin" command -v rke2) || fail "no rke2 binary found"
log "restoring snapshot $SNAPSHOT (request $ID) with $RKE2"
systemd-run --quiet --wait --collect --unit rke2-etcd-restore -p Type=exec -p RuntimeMaxSec=1500 -p KillMode=mixed \
  -p EnvironmentFile=-/etc/default/rke2-server -p EnvironmentFile=-/etc/sysconfig/rke2-server \
  -p EnvironmentFile=-/usr/local/lib/systemd/system/rke2-server.env -p EnvironmentFile=-/usr/lib/systemd/system/rke2-server.env \
  -p EnvironmentFile=-/opt/rke2/lib/systemd/system/rke2-server.env \
  "$RKE2" server --cluster-reset "--cluster-reset-restore-path=$SNAPSHOT"
rc=$?
[ $rc -eq 0 ] || fail "rke2 server --cluster-reset --cluster-reset-restore-path=$SNAPSHOT ended with $rc: $(journalctl -u rke2-etcd-restore --no-pager -o cat 2>/dev/null | grep -E 'level=(fatal|error)' | tail -n 1 | cut -c1-500)"
[ -d "$DATA/server/db/etcd" ] || fail "the reset ended with 0 but left no etcd data in $DATA/server/db/etcd"
mkdir -p "$DATA/server/manifests"
cat > "$DATA/server/manifests/rke2-etcd-restore.yaml" <<EOF
apiVersion: v1
kind: ConfigMap
metadata:
  name: rke2-etcd-restore
  namespace: kube-system
data:
  id: "$ID"
  snapshotName: "$SNAPSHOT"
  node: "$(hostname)"
  restoredAt: "$(date -u +%Y-%m-%dT%H:%M:%SZ)"
EOF
chmod 600 "$DATA/server/manifests/rke2-etcd-restore.yaml"
rm -f "$PENDING" "$DATA/etcd-restore.failed"
log "snapshot $SNAPSHOT restored; starting rke2-server with the restored data"
systemctl start rke2-server.service
`
)

// EtcdRestoreInput describes a restore of etcd on the first machine of a control plane that is rebuilt.
type EtcdRestoreInput struct {
	// ID identifies the restore request.
	ID string
	// SnapshotName is the name of the snapshot object in the S3 store.
	SnapshotName string
	// DataDir is the data directory of RKE2 on the node; empty means the default.
	DataDir string
	// NotAfter is the time after which the node restores nothing any more; zero means no limit.
	NotAfter time.Time
}

// ControlPlaneInput defines the context to generate a controlplane instance user data.
type ControlPlaneInput struct {
	BaseUserData
	secret.Certificates

	// EtcdRestore, when set on an init control plane, restores etcd from a snapshot before RKE2 starts.
	EtcdRestore *EtcdRestoreInput
	// EtcdRestoreCommand is derived from EtcdRestore.
	EtcdRestoreCommand string
}

// NewInitControlPlane returns the user data string to be used on a controlplane instance.
//
//nolint:gofumpt
func NewInitControlPlane(input *ControlPlaneInput) ([]byte, error) {
	input.Header = cloudConfigHeader
	input.WriteFiles = append(input.WriteFiles, input.AsFiles()...)
	input.WriteFiles = append(input.WriteFiles, input.ConfigFile)
	input.SentinelFileCommand = sentinelFileCommand

	if input.EtcdRestore != nil {
		command, err := etcdRestoreCommand(input.EtcdRestore)
		if err != nil {
			return nil, err
		}

		input.EtcdRestoreCommand = command
		input.WriteFiles = append(input.WriteFiles, bootstrapv1.File{
			Path:        EtcdRestoreScriptPath,
			Content:     etcdRestoreScript,
			Owner:       "root:root",
			Permissions: "0700",
		})
	}

	var err error

	input.AdditionalCloudInit, err = cleanupAdditionalCloudInit(input.AdditionalCloudInit)
	if err != nil {
		return nil, err
	}

	if err := cleanupArbitraryData(input.AdditionalArbitraryData); err != nil {
		return nil, err
	}

	controlPlaneCloudJoinWithVersion := fmt.Sprintf(controlPlaneCloudInit, input.RKE2Version)

	userData, err := generate("InitControlplane", controlPlaneCloudJoinWithVersion, input)
	if err != nil {
		return nil, err
	}

	return userData, nil
}

// restoreArgument matches what may be passed to the restore script unquoted: request ids, snapshot names and paths.
var restoreArgument = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._/-]{0,252}$`)

// etcdRestoreCommand returns the command that runs the restore script. Its arguments end up in a shell command on
// the node, so anything that is not a plain name is refused.
func etcdRestoreCommand(input *EtcdRestoreInput) (string, error) {
	dataDir := input.DataDir
	if dataDir == "" {
		dataDir = "/var/lib/rancher/rke2"
	}

	for name, value := range map[string]string{"id": input.ID, "snapshot name": input.SnapshotName} {
		if !restoreArgument.MatchString(value) || strings.Contains(value, "/") {
			return "", fmt.Errorf("etcd restore: %s %q is not a plain name", name, value)
		}
	}

	if !strings.HasPrefix(dataDir, "/") || !restoreArgument.MatchString(strings.TrimPrefix(dataDir, "/")) {
		return "", fmt.Errorf("etcd restore: data directory %q is not a plain absolute path", dataDir)
	}

	notAfter := int64(0)
	if !input.NotAfter.IsZero() {
		notAfter = input.NotAfter.Unix()
	}

	return fmt.Sprintf("%s %s %s %s %d", EtcdRestoreScriptPath, input.ID, input.SnapshotName, dataDir, notAfter), nil
}
