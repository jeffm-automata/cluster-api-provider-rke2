/*
Copyright 2026 SUSE.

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
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"gopkg.in/yaml.v3"
)

var _ = Describe("Init control plane that restores etcd from a snapshot", func() {
	const snapshot = "etcd-snapshot-cp-1-1796000000"

	It("restores between enabling and starting rke2-server and ships the script", func() {
		data, err := NewInitControlPlane(&ControlPlaneInput{
			BaseUserData: BaseUserData{AirGapped: true, PreRKE2Commands: []string{"echo pre"}, PostRKE2Commands: []string{"echo post"}},
			EtcdRestore:  &EtcdRestoreInput{ID: "r1", SnapshotName: snapshot, NotAfter: time.Unix(1796230000, 0)},
		})
		Expect(err).ToNot(HaveOccurred())

		parsed := struct {
			WriteFiles []struct {
				Path        string `yaml:"path"`
				Permissions string `yaml:"permissions"`
				Content     string `yaml:"content"`
			} `yaml:"write_files"`
			RunCmd []string `yaml:"runcmd"`
		}{}
		Expect(yaml.Unmarshal(data, &parsed)).To(Succeed(), "the user data must stay valid YAML")

		index := func(command string) int {
			for i, c := range parsed.RunCmd {
				if c == command {
					return i
				}
			}

			return -1
		}

		restore := index(EtcdRestoreScriptPath + " r1 " + snapshot + " /var/lib/rancher/rke2 1796230000")
		Expect(restore).To(BeNumerically(">", 0), "runcmd: %v", parsed.RunCmd)
		Expect(index("systemctl enable rke2-server.service")).To(Equal(restore - 1))
		Expect(index("systemctl start rke2-server.service")).To(Equal(-1), "only the script starts rke2-server, after a restore that succeeded")
		Expect(index("mkdir -p /run/cluster-api")).To(Equal(restore + 1))
		Expect(index("echo pre")).To(BeNumerically("<", restore))

		found := false

		for _, file := range parsed.WriteFiles {
			if file.Path == EtcdRestoreScriptPath {
				found = true

				Expect(file.Permissions).To(Equal("0700"))
				Expect(strings.TrimRight(file.Content, "\n")).To(Equal(strings.TrimRight(etcdRestoreScript, "\n")), "the script must survive the YAML unchanged")
			}
		}

		Expect(found).To(BeTrue())
		// The user data is rendered as a Jinja template on the node.
		Expect(etcdRestoreScript).ToNot(ContainSubstring("{{"))
		Expect(etcdRestoreScript).ToNot(ContainSubstring("{%"))
		Expect(etcdRestoreScript).ToNot(ContainSubstring("{#"))
	})

	It("uses the data directory of the node configuration", func() {
		data, err := NewInitControlPlane(&ControlPlaneInput{
			EtcdRestore: &EtcdRestoreInput{ID: "r1", SnapshotName: snapshot, DataDir: "/data/rke2"},
		})
		Expect(err).ToNot(HaveOccurred())
		Expect(string(data)).To(ContainSubstring(EtcdRestoreScriptPath+" r1 "+snapshot+" /data/rke2 0\""), "no limit is 0")
	})

	It("leaves an ordinary init control plane as it was", func() {
		data, err := NewInitControlPlane(&ControlPlaneInput{BaseUserData: BaseUserData{AirGapped: true}})
		Expect(err).ToNot(HaveOccurred())
		Expect(string(data)).ToNot(ContainSubstring("etcd-restore"))
		Expect(string(data)).To(ContainSubstring("  - 'systemctl enable rke2-server.service'\n  - 'systemctl start rke2-server.service'\n"))
	})

	DescribeTable("refuses arguments that are not plain names",
		func(input EtcdRestoreInput) {
			_, err := NewInitControlPlane(&ControlPlaneInput{EtcdRestore: &input})
			Expect(err).To(HaveOccurred())
		},
		Entry("a command in the snapshot name", EtcdRestoreInput{ID: "r1", SnapshotName: "x; reboot"}),
		Entry("a substitution in the snapshot name", EtcdRestoreInput{ID: "r1", SnapshotName: "$(reboot)"}),
		Entry("a path as snapshot name", EtcdRestoreInput{ID: "r1", SnapshotName: "../etc/passwd"}),
		Entry("an empty snapshot name", EtcdRestoreInput{ID: "r1"}),
		Entry("a space in the id", EtcdRestoreInput{ID: "r 1", SnapshotName: snapshot}),
		Entry("a relative data directory", EtcdRestoreInput{ID: "r1", SnapshotName: snapshot, DataDir: "data"}),
		Entry("a data directory with a command", EtcdRestoreInput{ID: "r1", SnapshotName: snapshot, DataDir: "/data; reboot"}),
	)

	Context("the script on a node", func() {
		var dir, data, bin, calls, notAfter, units string

		// blocked says whether a start of rke2-server is refused: the drop-in is there and so is the file it asserts absent.
		blocked := func() bool {
			dropIn, err := os.ReadFile(filepath.Join(units, "rke2-server.service.d", "00-etcd-restore.conf"))
			if err != nil {
				return false
			}

			pending := filepath.Join(data, "etcd-restore.pending")
			Expect(string(dropIn)).To(Equal("[Unit]\nAssertPathExists=!" + pending + "\n"))

			_, err = os.Stat(pending)

			return err == nil
		}

		// run executes the script with stand-ins for systemctl, systemd-run and journalctl.
		// resetExit is what the stand-in of `rke2 server --cluster-reset` ends with; with createEtcd it leaves etcd data.
		run := func(resetExit string, createEtcd bool) (int, string) {
			script := filepath.Join(dir, "restore.sh")
			Expect(os.WriteFile(script, []byte(etcdRestoreScript), 0o700)).To(Succeed())

			write := func(name, content string) {
				Expect(os.WriteFile(filepath.Join(bin, name), []byte("#!/bin/sh\n"+content+"\n"), 0o700)).To(Succeed())
			}

			write("systemctl", `echo "systemctl $*" >> "`+calls+`"
case "$1" in show) echo "{ path=`+filepath.Join(bin, "rke2")+` ; argv[]=rke2 server ; }";; esac`)
			write("rke2", "exit 0")
			write("journalctl", `echo 'time="x" level=fatal msg="etcd-snapshot: object not found"'`)

			create := ""
			if createEtcd {
				create = `mkdir -p "` + data + `/server/db/etcd"`
			}

			write("systemd-run", `echo "systemd-run $*" >> "`+calls+`"
`+create+`
exit `+resetExit)

			cmd := exec.Command("/bin/sh", script, "r1", snapshot, data, notAfter) //nolint:gosec
			cmd.Env = []string{"PATH=" + bin + ":/usr/bin:/bin", "RKE2_ETCD_RESTORE_UNIT_DIR=" + units}
			out, err := cmd.CombinedOutput()

			code := 0

			if err != nil {
				exitErr := &exec.ExitError{}
				Expect(err).To(BeAssignableToTypeOf(exitErr), string(out))
				code = cmd.ProcessState.ExitCode()
			}

			log, _ := os.ReadFile(calls)

			return code, string(out) + string(log)
		}

		BeforeEach(func() {
			if _, err := os.Stat("/bin/sh"); err != nil {
				Skip("no /bin/sh")
			}

			dir = GinkgoT().TempDir()
			notAfter = strconv.FormatInt(time.Now().Add(time.Hour).Unix(), 10)
			data = filepath.Join(dir, "rke2")
			bin = filepath.Join(dir, "bin")
			calls = filepath.Join(dir, "calls")
			units = filepath.Join(dir, "units")
			Expect(os.MkdirAll(data, 0o700)).To(Succeed())
			Expect(os.MkdirAll(bin, 0o700)).To(Succeed())
		})

		It("is valid shell", func() {
			cmd := exec.Command("/bin/sh", "-n")
			cmd.Stdin = strings.NewReader(etcdRestoreScript)
			out, err := cmd.CombinedOutput()
			Expect(err).ToNot(HaveOccurred(), string(out))
		})

		It("restores, and leaves the mark of the request for the control plane provider", func() {
			code, log := run("0", true)
			Expect(code).To(BeZero(), log)
			Expect(log).To(ContainSubstring("server --cluster-reset --cluster-reset-restore-path=" + snapshot))
			Expect(log).To(ContainSubstring(filepath.Join(bin, "rke2")), "the binary of rke2-server.service is used")
			Expect(blocked()).To(BeFalse(), "after a restore that succeeded rke2-server may start")
			Expect(log).To(MatchRegexp(`(?s)systemctl daemon-reload.*systemd-run.*systemctl start rke2-server.service`),
				"the start is blocked before the reset and rke2-server is started after it")

			manifest, err := os.ReadFile(filepath.Join(data, "server", "manifests", "rke2-etcd-restore.yaml"))
			Expect(err).ToNot(HaveOccurred())

			marker := struct {
				Kind     string            `yaml:"kind"`
				Metadata map[string]string `yaml:"metadata"`
				Data     map[string]string `yaml:"data"`
			}{}
			Expect(yaml.Unmarshal(manifest, &marker)).To(Succeed())
			Expect(marker.Kind).To(Equal("ConfigMap"))
			Expect(marker.Metadata).To(HaveKeyWithValue("name", "rke2-etcd-restore"))
			Expect(marker.Metadata).To(HaveKeyWithValue("namespace", "kube-system"))
			Expect(marker.Data).To(HaveKeyWithValue("id", "r1"))
			Expect(marker.Data).To(HaveKeyWithValue("snapshotName", snapshot))
		})

		It("keeps rke2-server from starting when the reset fails, so that no empty cluster starts", func() {
			code, log := run("1", false)
			Expect(code).To(Equal(1), log)
			Expect(blocked()).To(BeTrue())
			Expect(log).ToNot(ContainSubstring("systemctl start"))
			Expect(log).To(ContainSubstring("systemctl disable rke2-server.service"))
			Expect(log).To(ContainSubstring("object not found"), "the reason from the journal is reported")
			Expect(filepath.Join(data, "server", "manifests", "rke2-etcd-restore.yaml")).ToNot(BeAnExistingFile())
			Expect(filepath.Join(data, "etcd-restore.failed")).To(BeAnExistingFile())
		})

		It("keeps rke2-server from starting when the reset reports success but left no etcd data", func() {
			code, log := run("0", false)
			Expect(code).To(Equal(1), log)
			Expect(blocked()).To(BeTrue())
			Expect(log).ToNot(ContainSubstring("systemctl start"))
			Expect(filepath.Join(data, "server", "manifests", "rke2-etcd-restore.yaml")).ToNot(BeAnExistingFile())
		})

		It("restores nothing and starts nothing when the start cannot be blocked", func() {
			Expect(os.WriteFile(units, []byte("not a directory"), 0o600)).To(Succeed())

			code, log := run("0", true)
			Expect(code).To(Equal(1), log)
			Expect(log).ToNot(ContainSubstring("systemd-run"))
			Expect(log).ToNot(ContainSubstring("systemctl start"))
		})

		It("restores a node on which an earlier attempt was interrupted", func() {
			// etcd data that a reset left half done, and the mark that the restore had not finished.
			Expect(os.MkdirAll(filepath.Join(data, "server", "db", "etcd"), 0o700)).To(Succeed())
			Expect(os.WriteFile(filepath.Join(data, "etcd-restore.pending"), nil, 0o600)).To(Succeed())

			code, log := run("0", true)
			Expect(code).To(BeZero(), log)
			Expect(log).To(ContainSubstring("systemd-run"))
			Expect(blocked()).To(BeFalse())
		})

		It("restores nothing after the time limit of the request, and keeps rke2-server from starting", func() {
			// A machine that the infrastructure provider built again from the bootstrap data of an old restore.
			notAfter = strconv.FormatInt(time.Now().Add(-time.Minute).Unix(), 10)

			code, log := run("0", true)
			Expect(code).To(Equal(1), log)
			Expect(log).To(ContainSubstring("expired"))
			Expect(blocked()).To(BeTrue())
			Expect(log).ToNot(ContainSubstring("systemctl start"))
			Expect(log).ToNot(ContainSubstring("systemd-run"))
			Expect(filepath.Join(data, "server", "manifests", "rke2-etcd-restore.yaml")).ToNot(BeAnExistingFile())
		})

		It("restores without a time limit when none is given", func() {
			notAfter = "0"

			code, log := run("0", true)
			Expect(code).To(BeZero(), log)
			Expect(filepath.Join(data, "server", "manifests", "rke2-etcd-restore.yaml")).To(BeAnExistingFile())
		})

		It("refuses a time limit that is not a number", func() {
			notAfter = "soon"

			code, log := run("0", true)
			Expect(code).To(Equal(1), log)
			Expect(log).ToNot(ContainSubstring("systemd-run"))
		})

		It("restores nothing on a node that already has etcd data", func() {
			Expect(os.MkdirAll(filepath.Join(data, "server", "db", "etcd"), 0o700)).To(Succeed())

			code, log := run("1", false)
			Expect(code).To(BeZero(), log)
			Expect(log).ToNot(ContainSubstring("systemd-run"))
			Expect(log).To(ContainSubstring("systemctl start rke2-server.service"), "an ordinary start, as without a restore")
			Expect(blocked()).To(BeFalse())
			Expect(filepath.Join(data, "server", "manifests", "rke2-etcd-restore.yaml")).ToNot(BeAnExistingFile())
		})
	})
})
