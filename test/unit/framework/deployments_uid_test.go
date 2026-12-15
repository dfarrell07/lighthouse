/*
SPDX-License-Identifier: Apache-2.0

Copyright Contributors to the Submariner project.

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

package framework_test

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/onsi/gomega"
	lh "github.com/submariner-io/lighthouse/test/e2e/framework"
	sy "github.com/submariner-io/shipyard/test/e2e/framework"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
)

const nginxBuilder = "nginx"

type uidPodCapture struct {
	mu          sync.Mutex
	pods        []*corev1.PodSpec
	discoveries int
}

func (c *uidPodCapture) add(spec *corev1.PodSpec) {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.pods = append(c.pods, spec)
}

func (c *uidPodCapture) noteDiscovery() {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.discoveries++
}

func (c *uidPodCapture) discoveryCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()

	return c.discoveries
}

func (c *uidPodCapture) snapshot() []*corev1.PodSpec {
	c.mu.Lock()
	defer c.mu.Unlock()

	return append([]*corev1.PodSpec(nil), c.pods...)
}

// The HTTP fixture supplies discovery and captures real Deployment builder output.
// Its Running pod response bypasses controller execution, not API discovery.
func uidTestClient(t *testing.T, openshift bool, discoveryStatus int32, captured *uidPodCapture,
	responseBody ...string,
) *kubernetes.Clientset {
	t.Helper()

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")

		switch {
		case r.URL.Path == "/apis":
			captured.noteDiscovery()

			if r.Header.Get("Accept") != "application/json" {
				t.Errorf("discovery Accept header: %q", r.Header.Get("Accept"))
			}

			if len(responseBody) > 0 {
				_, _ = fmt.Fprint(w, responseBody[0])

				return
			}

			if discoveryStatus != http.StatusOK {
				w.WriteHeader(int(discoveryStatus))
				_ = json.NewEncoder(w).Encode(metav1.Status{
					TypeMeta: metav1.TypeMeta{Kind: "Status", APIVersion: "v1"},
					Status:   "Failure", Message: fmt.Sprintf("discovery unavailable (HTTP %d)", discoveryStatus),
					Code: discoveryStatus,
				})

				return
			}

			groups := &metav1.APIGroupList{TypeMeta: metav1.TypeMeta{Kind: "APIGroupList", APIVersion: "v1"}}

			if openshift {
				version := metav1.GroupVersionForDiscovery{GroupVersion: "security.openshift.io/v1", Version: "v1"}
				groups.Groups = []metav1.APIGroup{{
					Name: "security.openshift.io", Versions: []metav1.GroupVersionForDiscovery{version}, PreferredVersion: version,
				}}
			}

			_ = json.NewEncoder(w).Encode(groups)
		case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/deployments"):
			var deployment appsv1.Deployment
			if err := json.NewDecoder(r.Body).Decode(&deployment); err != nil {
				t.Error(err)
				w.WriteHeader(http.StatusBadRequest)

				return
			}
			captured.add(&deployment.Spec.Template.Spec)
			_ = json.NewEncoder(w).Encode(deployment)
		case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/pods"):
			_ = json.NewEncoder(w).Encode(corev1.PodList{
				TypeMeta: metav1.TypeMeta{Kind: "PodList", APIVersion: "v1"},
				Items:    []corev1.Pod{{Status: corev1.PodStatus{Phase: corev1.PodRunning}}},
			})
		default:
			t.Errorf("unexpected request: %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(server.Close)

	client, err := kubernetes.NewForConfig(&rest.Config{
		Host:          server.URL,
		ContentConfig: rest.ContentConfig{ContentType: "application/json", AcceptContentTypes: "application/json"},
	})
	if err != nil {
		t.Fatal(err)
	}

	return client
}

func TestNettestDeploymentUIDPerCluster(t *testing.T) {
	preserveUIDTestGlobals(t)
	var kubernetesCapture, openshiftCapture, thirdCapture uidPodCapture
	sy.KubeClients = []*kubernetes.Clientset{
		uidTestClient(t, false, http.StatusOK, &kubernetesCapture),
		uidTestClient(t, true, http.StatusOK, &openshiftCapture),
		uidTestClient(t, true, http.StatusOK, &thirdCapture),
	}
	sy.TestContext.OperationTimeout = 2
	sy.TestContext.NettestImageURL = "example.test/nettest:root-default-compatible"
	f := &lh.Framework{Framework: sy.NewBareFramework("uid-proof")}
	f.Namespace = "uid-proof"
	// Alternate all three target clusters and repeat indices to detect accidental caching or cluster-A reuse.
	captures := []*uidPodCapture{&kubernetesCapture, &openshiftCapture, &thirdCapture}
	for _, cluster := range []sy.ClusterIndex{sy.ClusterB, sy.ClusterC, sy.ClusterA, sy.ClusterC, sy.ClusterB} {
		assertUIDDiscoveryTarget(t, captures, cluster, func() { f.NewNginxDeployment(cluster) })
		assertUIDDiscoveryTarget(t, captures, cluster, func() { f.NewNetShootDeploymentInNS(cluster, f.Namespace) })
	}

	kubernetesPods, openshiftPods, thirdPods := kubernetesCapture.snapshot(), openshiftCapture.snapshot(), thirdCapture.snapshot()
	if len(kubernetesPods) != 2 || len(openshiftPods) != 4 || len(thirdPods) != 4 {
		t.Fatalf("captured %d cluster-A, %d cluster-B, and %d cluster-C pods", len(kubernetesPods), len(openshiftPods), len(thirdPods))
	}

	for name, specs := range map[string][]*corev1.PodSpec{
		"Kubernetes": kubernetesPods, "OpenShift-B": openshiftPods, "OpenShift-C": thirdPods,
	} {
		for _, spec := range specs {
			uid := spec.SecurityContext.RunAsUser
			if name == "Kubernetes" && (uid == nil || *uid != 10000) {
				t.Fatalf("Kubernetes UID=%v", uid)
			}

			if name != "Kubernetes" && uid != nil {
				t.Fatalf("OpenShift UID override: %d", *uid)
			}
			assertNettestHardening(t, spec)
		}
	}
}

func assertUIDDiscoveryTarget(t *testing.T, captures []*uidPodCapture, target sy.ClusterIndex, build func()) {
	t.Helper()

	before := make([]int, len(captures))
	for i, capture := range captures {
		before[i] = capture.discoveryCount()
	}

	build()

	for i, capture := range captures {
		expected := before[i]
		if sy.ClusterIndex(i) == target {
			expected++
		}

		if actual := capture.discoveryCount(); actual != expected {
			t.Errorf("target cluster %d: cluster %d discovery count=%d, want %d", target, i, actual, expected)
		}
	}
}

func assertNettestHardening(t *testing.T, spec *corev1.PodSpec) {
	t.Helper()
	g := gomega.NewWithT(t)
	g.Expect(spec.SecurityContext.RunAsNonRoot).To(gomega.HaveValue(gomega.BeTrue()))
	g.Expect(spec.SecurityContext.SeccompProfile.Type).To(gomega.Equal(corev1.SeccompProfileTypeRuntimeDefault))
	g.Expect(spec.AutomountServiceAccountToken).To(gomega.HaveValue(gomega.BeFalse()))
	sc := spec.Containers[0].SecurityContext
	g.Expect(sc.ReadOnlyRootFilesystem).To(gomega.HaveValue(gomega.BeTrue()))
	g.Expect(sc.AllowPrivilegeEscalation).To(gomega.HaveValue(gomega.BeFalse()))
	g.Expect(sc.Capabilities.Drop).To(gomega.Equal([]corev1.Capability{"ALL"}))
	g.Expect(spec.Containers[0].Resources.Requests.Cpu().String()).To(gomega.Equal("100m"))
	g.Expect(spec.Containers[0].Resources.Limits.Memory().String()).To(gomega.Equal("256Mi"))
}

func TestNettestBuildersRejectDiscoveryFailure(t *testing.T) {
	preserveUIDTestGlobals(t)

	for _, status := range []int32{http.StatusForbidden, http.StatusServiceUnavailable} {
		for _, builder := range []string{nginxBuilder, "netshoot"} {
			t.Run(fmt.Sprintf("%s/HTTP%d", builder, status), func(t *testing.T) {
				var captured uidPodCapture
				sy.KubeClients = []*kubernetes.Clientset{uidTestClient(t, false, status, &captured)}
				f := &lh.Framework{Framework: sy.NewBareFramework("uid-proof")}

				defer func() {
					failure := recover()
					if failure == nil {
						t.Error("builder ignored discovery failure")
					} else {
						g := gomega.NewWithT(t)
						g.Expect(failure).To(gomega.BeAssignableToTypeOf(""))
						g.Expect(failure).To(gomega.ContainSubstring("discover API groups for nettest UID selection"))
						g.Expect(failure).To(gomega.ContainSubstring("Code: %d", status))
					}

					if len(captured.snapshot()) != 0 {
						t.Error("Deployment created despite discovery failure")
					}
				}()

				if builder == nginxBuilder {
					f.NewNginxDeployment(sy.ClusterA)
				} else {
					f.NewNetShootDeploymentInNS(sy.ClusterA, "uid-proof")
				}
			})
		}
	}
}

// These tests mutate process globals and intentionally do not run in parallel.
func preserveUIDTestGlobals(t *testing.T) {
	t.Helper()

	oldClients, oldContext, oldGomega := sy.KubeClients, sy.TestContext, gomega.Default
	contextCopy := *oldContext
	sy.TestContext = &contextCopy
	t.Cleanup(func() {
		sy.KubeClients, sy.TestContext, gomega.Default = oldClients, oldContext, oldGomega
	})

	gomega.Default = gomega.NewGomega(func(message string, _ ...int) { panic(message) })
}

func uidStalledDiscoveryClient(t *testing.T, captured *uidPodCapture) (*kubernetes.Clientset, <-chan struct{}) {
	t.Helper()

	cancelled := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/deployments") {
			captured.add(&corev1.PodSpec{})
			t.Error("Deployment submitted before discovery completed")
			w.WriteHeader(http.StatusInternalServerError)

			return
		}

		if r.URL.Path != "/apis" || r.Header.Get("Accept") != "application/json" {
			t.Errorf("unexpected request: %s %s Accept=%q", r.Method, r.URL.Path, r.Header.Get("Accept"))
		}

		if r.Header.Get("Authorization") != "Bearer uid-test-token" {
			t.Errorf("request did not reuse authenticated client: %q", r.Header.Get("Authorization"))
		}

		select {
		case <-r.Context().Done():
			close(cancelled)
		case <-time.After(5 * time.Second):
			w.WriteHeader(http.StatusGatewayTimeout)
		}
	}))
	t.Cleanup(server.Close)

	client, err := kubernetes.NewForConfig(&rest.Config{Host: server.URL, BearerToken: "uid-test-token"})
	if err != nil {
		t.Fatal(err)
	}

	return client, cancelled
}

func TestNettestBuildersBoundDiscovery(t *testing.T) {
	for _, builder := range []string{nginxBuilder, "netshoot"} {
		t.Run(builder, func(t *testing.T) {
			preserveUIDTestGlobals(t)
			var captured uidPodCapture
			client, cancelled := uidStalledDiscoveryClient(t, &captured)
			sy.KubeClients = []*kubernetes.Clientset{client}
			sy.TestContext.OperationTimeout = 1
			f := &lh.Framework{Framework: sy.NewBareFramework("uid-proof")}
			started := time.Now()
			assertUIDBuilderFailure(t, f, builder, "context deadline exceeded")

			if time.Since(started) > 5*time.Second {
				t.Error("discovery exceeded its configured operation timeout")
			}

			select {
			case <-cancelled:
			case <-time.After(time.Second):
				t.Error("server did not observe discovery request cancellation")
			}

			if len(captured.snapshot()) != 0 {
				t.Error("Deployment created despite discovery timeout")
			}
		})
	}
}

func TestNettestBuildersRejectZeroDiscoveryBudget(t *testing.T) {
	for _, builder := range []string{nginxBuilder, "netshoot"} {
		t.Run(builder, func(t *testing.T) {
			preserveUIDTestGlobals(t)
			var captured uidPodCapture
			sy.KubeClients = []*kubernetes.Clientset{uidTestClient(t, false, http.StatusOK, &captured)}
			sy.TestContext.OperationTimeout = 0
			f := &lh.Framework{Framework: sy.NewBareFramework("uid-proof")}
			assertUIDBuilderFailure(t, f, builder, "context deadline exceeded")

			if len(captured.snapshot()) != 0 {
				t.Error("Deployment created despite an expired discovery budget")
			}
		})
	}
}

func assertUIDBuilderFailure(t *testing.T, f *lh.Framework, builder, expected string) {
	t.Helper()

	defer func() {
		failure := recover()
		if failure == nil {
			t.Error("builder ignored discovery failure")
			return
		}

		g := gomega.NewWithT(t)
		g.Expect(failure).To(gomega.BeAssignableToTypeOf(""))
		g.Expect(failure).To(gomega.ContainSubstring("discover API groups for nettest UID selection"))
		g.Expect(failure).To(gomega.ContainSubstring(expected))
	}()

	if builder == nginxBuilder {
		f.NewNginxDeployment(sy.ClusterA)
	} else {
		f.NewNetShootDeploymentInNS(sy.ClusterA, "uid-proof")
	}
}

func TestNettestBuildersRejectInvalidDiscoveryResponses(t *testing.T) {
	for _, testCase := range []struct{ name, body, expected string }{
		{"empty-object", `{}`, "Kind"},
		{"json-null", `null`, "Kind"},
		{"missing-kind", `{"groups":[{"name":"security.openshift.io"}]}`, "Kind"},
		{"status-success", `{"apiVersion":"v1","kind":"Status","status":"Success"}`, "expected APIGroupList"},
		{"pod-list", `{"apiVersion":"v1","kind":"PodList","items":[]}`, "PodList"},
		{"malformed-json", `{"apiVersion":`, "json parse error"},
		{"empty-body", ``, "Kind"},
	} {
		for _, builder := range []string{nginxBuilder, "netshoot"} {
			t.Run(testCase.name+"/"+builder, func(t *testing.T) {
				preserveUIDTestGlobals(t)
				var captured uidPodCapture
				sy.KubeClients = []*kubernetes.Clientset{uidTestClient(t, false, http.StatusOK, &captured, testCase.body)}
				f := &lh.Framework{Framework: sy.NewBareFramework("uid-proof")}
				assertUIDBuilderFailure(t, f, builder, testCase.expected)

				if len(captured.snapshot()) != 0 {
					t.Error("Deployment created from an invalid API group discovery response")
				}
			})
		}
	}
}

func TestNettestBuildersAcceptValidEmptyAPIGroupList(t *testing.T) {
	for _, builder := range []string{nginxBuilder, "netshoot"} {
		t.Run(builder, func(t *testing.T) {
			preserveUIDTestGlobals(t)
			var captured uidPodCapture
			sy.KubeClients = []*kubernetes.Clientset{uidTestClient(t, false, http.StatusOK, &captured,
				`{"apiVersion":"v1","kind":"APIGroupList","groups":[]}`)}

			f := &lh.Framework{Framework: sy.NewBareFramework("uid-proof")}
			if builder == nginxBuilder {
				f.NewNginxDeployment(sy.ClusterA)
			} else {
				f.NewNetShootDeploymentInNS(sy.ClusterA, "uid-proof")
			}

			pods := captured.snapshot()
			if len(pods) != 1 || pods[0].SecurityContext.RunAsUser == nil || *pods[0].SecurityContext.RunAsUser != 10000 {
				t.Fatal("valid empty APIGroupList did not preserve plain-Kubernetes UID")
			}
		})
	}
}
