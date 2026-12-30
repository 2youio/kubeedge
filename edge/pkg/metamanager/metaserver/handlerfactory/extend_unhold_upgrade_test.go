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

package handlerfactory

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/agiledragon/gomonkey/v2"
	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/fake"

	beehiveContext "github.com/kubeedge/beehive/pkg/core/context"
	"github.com/kubeedge/beehive/pkg/core/model"
	"github.com/kubeedge/kubeedge/keadm/cmd/keadm/app/cmd/util/metaclient"
)

func TestUnholdUpgradeNamespace(t *testing.T) {
	held := &v1.Pod{
		ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "p", Annotations: map[string]string{"edge.kubeedge.io/hold-upgrade": "true"}},
		Status:     v1.PodStatus{Phase: v1.PodPending},
	}
	for requestNamespace, wantCode := range map[string]int{"": http.StatusOK, "ns": http.StatusOK, "mine": http.StatusBadRequest} {
		sent := ""
		patches := gomonkey.NewPatches()
		patches.ApplyFunc(metaclient.KubeClient, func() (kubernetes.Interface, error) { return fake.NewSimpleClientset(held), nil }).
			ApplyFunc(beehiveContext.Send, func(_ string, msg model.Message) { sent = msg.GetResource() })
		w := httptest.NewRecorder()
		new(Factory).UnholdUpgrade(requestNamespace).ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/", strings.NewReader("ns/p")))
		patches.Reset()
		if w.Code != wantCode || (sent == "ns/pod/p") != (wantCode == http.StatusOK) {
			t.Errorf("request for namespace %q: answer = %d %s, sent %q, want %d", requestNamespace, w.Code, w.Body, sent, wantCode)
		}
	}
}
