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
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	lhframework "github.com/submariner-io/lighthouse/test/e2e/framework"
	"github.com/submariner-io/shipyard/test/e2e/framework"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
)

var _ = Describe("Nettest helper Deployments", func() {
	var (
		openShift *fakeCluster
		plain     *fakeCluster
		f         *lhframework.Framework
	)

	BeforeEach(func() {
		openShift = &fakeCluster{openShift: true}
		plain = &fakeCluster{}

		oldClients := framework.KubeClients
		DeferCleanup(func() { framework.KubeClients = oldClients })

		framework.KubeClients = []*kubernetes.Clientset{plain.start(), openShift.start()}

		f = &lhframework.Framework{Framework: framework.NewBareFramework("nettest-uid")}
		f.Namespace = "nettest-uid"
	})

	DescribeTable("should leave the UID to SCC admission only on the cluster that serves security.openshift.io",
		func(build func(*lhframework.Framework, framework.ClusterIndex)) {
			build(f, framework.ClusterB)
			build(f, framework.ClusterA)

			Expect(openShift.podSpecs()).To(HaveLen(1))
			Expect(openShift.podSpecs()[0].SecurityContext.RunAsUser).To(BeNil())

			Expect(plain.podSpecs()).To(HaveLen(1))
			Expect(plain.podSpecs()[0].SecurityContext.RunAsUser).To(HaveValue(Equal(int64(10000))))
		},
		Entry("for nginx-demo", buildNginx),
		Entry("for netshoot", buildNetShoot),
	)

	It("should fail without creating the Deployment when API discovery fails", func() {
		oldTimeout := framework.TestContext.OperationTimeout
		DeferCleanup(func() { framework.TestContext.OperationTimeout = oldTimeout })

		framework.TestContext.OperationTimeout = 1
		plain.failDiscovery = true

		Expect(InterceptGomegaFailure(func() { buildNginx(f, framework.ClusterA) })).To(
			MatchError(ContainSubstring("discover API groups for nettest UID selection")))
		Expect(plain.podSpecs()).To(BeEmpty())
	})
})

func buildNginx(f *lhframework.Framework, cluster framework.ClusterIndex) {
	f.NewNginxDeployment(context.Background(), cluster)
}

func buildNetShoot(f *lhframework.Framework, cluster framework.ClusterIndex) {
	f.NewNetShootDeployment(context.Background(), cluster)
}

// fakeCluster serves API discovery and records the pod templates of created Deployments. It reports a Running pod so
// the builders' wait completes.
type fakeCluster struct {
	specs         []*corev1.PodSpec
	mutex         sync.Mutex
	failDiscovery bool
	openShift     bool
}

func (c *fakeCluster) start() *kubernetes.Clientset {
	server := httptest.NewServer(http.HandlerFunc(c.serve))
	DeferCleanup(server.Close)

	client, err := kubernetes.NewForConfig(&rest.Config{
		Host:          server.URL,
		ContentConfig: rest.ContentConfig{ContentType: "application/json"},
	})
	Expect(err).NotTo(HaveOccurred())

	return client
}

func (c *fakeCluster) serve(w http.ResponseWriter, r *http.Request) {
	defer GinkgoRecover()

	w.Header().Set("Content-Type", "application/json")

	switch {
	case r.URL.Path == "/apis":
		c.serveDiscovery(w)
	case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/deployments"):
		deployment := &appsv1.Deployment{}
		Expect(json.NewDecoder(r.Body).Decode(deployment)).To(Succeed())

		c.mutex.Lock()
		c.specs = append(c.specs, &deployment.Spec.Template.Spec)
		c.mutex.Unlock()

		Expect(json.NewEncoder(w).Encode(deployment)).To(Succeed())
	case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/pods"):
		Expect(json.NewEncoder(w).Encode(&corev1.PodList{
			TypeMeta: metav1.TypeMeta{Kind: "PodList", APIVersion: "v1"},
			Items:    []corev1.Pod{{Status: corev1.PodStatus{Phase: corev1.PodRunning}}},
		})).To(Succeed())
	default:
		w.WriteHeader(http.StatusNotFound)
	}
}

func (c *fakeCluster) serveDiscovery(w http.ResponseWriter) {
	if c.failDiscovery {
		w.WriteHeader(http.StatusForbidden)
		return
	}

	groups := &metav1.APIGroupList{TypeMeta: metav1.TypeMeta{Kind: "APIGroupList", APIVersion: "v1"}}
	if c.openShift {
		groups.Groups = []metav1.APIGroup{{Name: "security.openshift.io"}}
	}

	Expect(json.NewEncoder(w).Encode(groups)).To(Succeed())
}

func (c *fakeCluster) podSpecs() []*corev1.PodSpec {
	c.mutex.Lock()
	defer c.mutex.Unlock()

	return c.specs
}
