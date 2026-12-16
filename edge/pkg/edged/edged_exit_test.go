/*
Copyright 2026 The KubeEdge Authors.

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

package edged

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/component-base/featuregate"
	kubeletoptions "k8s.io/kubernetes/cmd/kubelet/app/options"
	"k8s.io/kubernetes/pkg/kubelet"
	kubeletconfig "k8s.io/kubernetes/pkg/kubelet/apis/config"

	beehiveContext "github.com/kubeedge/beehive/pkg/core/context"
	kefeatures "github.com/kubeedge/kubeedge/pkg/features"
)

// The child process gets the containerd socket path and the moduleRestart gate in these.
const (
	childSocketEnv  = "EDGED_TEST_CHILD_SOCKET"
	childRestartEnv = "EDGED_TEST_CHILD_MODULE_RESTART"
)

// preInitOnly is the part of the kubelet's start that fails when the container
// runtime does not answer: it leaves RemoteRuntimeService nil.
func preInitOnly(_ context.Context, s *kubeletoptions.KubeletServer, d *kubelet.Dependencies, _ featuregate.FeatureGate) error {
	return kubelet.PreInitRuntimeService(&s.KubeletConfiguration, d)
}

func newEdgedWithoutRuntime(socket string) *edged {
	s := &kubeletoptions.KubeletServer{}
	s.KubeletConfiguration = kubeletconfig.KubeletConfiguration{
		ContainerRuntimeEndpoint: "unix://" + socket,
		RuntimeRequestTimeout:    metav1.Duration{Duration: 2 * time.Second},
		ReadOnlyPort:             1, // nothing listens there, so the kubelet never looks healthy
	}
	return &edged{KubeletServer: s, KubeletDeps: &kubelet.Dependencies{}, context: context.Background()}
}

// TestChildStart is the child process of startInChild.
func TestChildStart(t *testing.T) {
	socket := os.Getenv(childSocketEnv)
	if socket == "" {
		t.Skip("runs only as a child process")
	}
	if err := kefeatures.DefaultMutableFeatureGate.Set("moduleRestart=" + os.Getenv(childRestartEnv)); err != nil {
		t.Fatal(err)
	}
	beehiveContext.InitContext([]string{"channel"})
	DefaultRunLiteKubelet = preInitOnly
	newEdgedWithoutRuntime(socket).Start()
}

// startInChild runs the real Start without a container runtime in a child process,
// as Start ends the process, and returns the child's exit code and output.
func startInChild(t *testing.T, moduleRestart string) (int, string) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestChildStart$")
	cmd.Env = append(os.Environ(),
		childSocketEnv+"="+filepath.Join(t.TempDir(), "containerd.sock"), childRestartEnv+"="+moduleRestart)
	out, err := cmd.CombinedOutput()
	var exitErr *exec.ExitError
	if !errors.As(err, &exitErr) {
		t.Fatalf("the child did not fail: %v\n%s", err, out)
	}
	return exitErr.ExitCode(), string(out)
}

func TestStartWithoutContainerRuntime(t *testing.T) {
	for _, tc := range []struct {
		name, moduleRestart string
		code                int
		want                string
	}{
		// klog.Exitf exits with code 1; systemd starts edgecore again.
		{"moduleRestart off", "false", 1, "Start edged failed, err: "},
		// beehive starts a module again only after a panic, which exits with code 2 here.
		{"moduleRestart on", "true", 2, "panic: "},
	} {
		t.Run(tc.name, func(t *testing.T) {
			code, out := startInChild(t, tc.moduleRestart)
			if code != tc.code {
				t.Errorf("exit code = %d, want %d", code, tc.code)
			}
			for _, want := range []string{tc.want, "validate CRI v1 runtime API", "the CRI client is not set up"} {
				if !strings.Contains(out, want) {
					t.Errorf("the output lacks %q", want)
				}
			}
			if strings.Contains(out, "nil pointer dereference") {
				t.Error("nil pointer panic")
			}
			if t.Failed() {
				t.Logf("child output:\n%s", out)
			}
		})
	}
}

// TestCleanupContainersWithoutRuntimeService calls the cleanup after a failed init.
func TestCleanupContainersWithoutRuntimeService(t *testing.T) {
	e := newEdgedWithoutRuntime(filepath.Join(t.TempDir(), "containerd.sock"))
	if err := kubelet.PreInitRuntimeService(&e.KubeletServer.KubeletConfiguration, e.KubeletDeps); err == nil {
		t.Fatal("PreInitRuntimeService succeeded without a container runtime")
	}
	if e.KubeletDeps.RemoteRuntimeService != nil {
		t.Fatal("RemoteRuntimeService is set after a failed init")
	}
	e.cleanupContainers()

	(&edged{}).cleanupContainers()
}
