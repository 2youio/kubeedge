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

package application

import (
	"net/http"
	"net/http/httptest"
	"path"
	"reflect"
	"strings"
	"testing"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/rest"

	"github.com/kubeedge/kubeedge/pkg/metaserver"
)

// recordingAPIServer returns a Center whose dynamic client talks to a fake kube-apiserver, and
// the requests that this server got. The real client is used because it builds the URL.
func recordingAPIServer(t *testing.T) (*Center, *[]string) {
	t.Helper()
	var requests []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		requests = append(requests, req.Method+" "+req.URL.Path)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"apiVersion":"v1","kind":"Answer","metadata":{"name":"x"}}`))
	}))
	t.Cleanup(server.Close)
	client, err := dynamic.NewForConfig(&rest.Config{Host: server.URL})
	if err != nil {
		t.Fatal(err)
	}
	return &Center{dynamicClient: client, HandlerCenter: &mockHandlerCenter{}}, &requests
}

func newApp(t *testing.T, verb metaserver.ApplicationVerb, key, subresource string) *metaserver.Application {
	t.Helper()
	_, _, name := metaserver.ParseKey(key)
	var option, body interface{}
	switch verb {
	case metaserver.Get:
		option = metav1.GetOptions{}
	case metaserver.List, metaserver.Watch:
		option = metav1.ListOptions{}
	case metaserver.Delete:
		option = metav1.DeleteOptions{}
	case metaserver.Patch:
		option = metaserver.PatchInfo{Name: name, PatchType: types.MergePatchType, Data: []byte(`{}`), Subresources: []string{subresource}}
	default:
		option = metav1.CreateOptions{}
		body = map[string]interface{}{"apiVersion": "v1", "kind": "Object", "metadata": map[string]interface{}{"name": name}}
	}
	app, err := metaserver.NewApplication(key, verb, "edge-node", subresource, option, body)
	if err != nil {
		t.Fatal(err)
	}
	return app
}

var (
	readVerbs  = []metaserver.ApplicationVerb{metaserver.Get, metaserver.List, metaserver.Watch}
	writeVerbs = []metaserver.ApplicationVerb{metaserver.Create, metaserver.Update, metaserver.UpdateStatus, metaserver.Patch, metaserver.Delete}
)

func TestProcessApplicationKubeEdgeOwnObjects(t *testing.T) {
	own := []string{
		"/policy.kubeedge.io/v1alpha1/serviceaccountaccesses/ns/sa",
		"/reliablesyncs.kubeedge.io/v1alpha1/objectsyncs/ns/edge-node.uid",
		"/reliablesyncs.kubeedge.io/v1alpha1/clusterobjectsyncs/null/edge-node.uid",
		"/policy.kubeedge.io/v1beta9/another/ns/name",
	}
	for _, key := range own {
		for _, subresource := range []string{"", "status"} {
			for _, verb := range writeVerbs {
				center, requests := recordingAPIServer(t)
				_, err := center.ProcessApplication(newApp(t, verb, key, subresource))
				if !apierrors.IsForbidden(err) {
					t.Errorf("%s %s %q: error = %v, want Forbidden", verb, key, subresource, err)
				} else if !strings.Contains(err.Error(), "only cloudcore writes") {
					t.Errorf("%s %s %q: error %q does not name the reason", verb, key, subresource, err)
				}
				if len(*requests) != 0 {
					t.Errorf("%s %s %q reached kube-apiserver: %v", verb, key, subresource, *requests)
				}
			}
		}
		for _, verb := range readVerbs {
			center, _ := recordingAPIServer(t)
			if _, err := center.ProcessApplication(newApp(t, verb, key, "")); err != nil {
				t.Errorf("%s %s: error = %v, want none", verb, key, err)
			}
		}
	}
	for _, key := range []string{"/core/v1/configmaps/ns/settings", "/rules.kubeedge.io/v1/rules/ns/rule", "/policy/v1/poddisruptionbudgets/ns/pdb"} {
		for _, verb := range writeVerbs {
			center, requests := recordingAPIServer(t)
			app := newApp(t, verb, key, "")
			if verb == metaserver.Create {
				app.Key = path.Dir(key) + "/null"
			}
			if _, err := center.ProcessApplication(app); err != nil {
				t.Errorf("%s %s: error = %v, want none", verb, key, err)
			}
			if len(*requests) != 1 {
				t.Errorf("%s %s: requests = %v, want one", verb, key, *requests)
			}
		}
	}
}

func TestProcessApplicationSubresource(t *testing.T) {
	const key = "/apps/v1/deployments/ns/web"
	const url = "/apis/apps/v1/namespaces/ns/deployments/web"
	tests := []struct {
		verb        metaserver.ApplicationVerb
		subresource string
		want        []string
	}{
		{metaserver.Get, "", []string{"GET " + url}},
		{metaserver.Get, "scale", []string{"GET " + url + "/scale"}},
		{metaserver.Delete, "", []string{"DELETE " + url}},
		{metaserver.Delete, "scale", []string{"DELETE " + url + "/scale"}},
		{metaserver.Update, "scale", []string{"PUT " + url + "/scale"}},
		{metaserver.Patch, "scale", []string{"PATCH " + url + "/scale"}},
		// These have no subresource in kube-apiserver, so they must not turn into the objects.
		{metaserver.List, "scale", nil},
		{metaserver.Watch, "scale", nil},
		// A program in a pod writes the reply.
		{metaserver.Get, "proxy", nil},
		{metaserver.Create, "proxy", nil},
		{metaserver.Update, "proxy", nil},
		{metaserver.Patch, "proxy", nil},
		{metaserver.Delete, "proxy", nil},
		{metaserver.Get, "log", nil},
	}
	for _, tt := range tests {
		center, requests := recordingAPIServer(t)
		_, err := center.ProcessApplication(newApp(t, tt.verb, key, tt.subresource))
		if refused := apierrors.IsMethodNotSupported(err); refused != (tt.want == nil) || (err != nil && !refused) {
			t.Errorf("%s %q: error = %v, want a refusal: %v", tt.verb, tt.subresource, err, tt.want == nil)
		}
		if len(*requests) != len(tt.want) || (len(tt.want) > 0 && !reflect.DeepEqual(*requests, tt.want)) {
			t.Errorf("%s %q: requests = %v, want %v", tt.verb, tt.subresource, *requests, tt.want)
		}
	}
}

func TestProcessApplicationNamespaceSubresource(t *testing.T) {
	for _, subresource := range []string{"", "status", "finalize"} {
		center, requests := recordingAPIServer(t)
		if _, err := center.ProcessApplication(newApp(t, metaserver.Update, "/core/v1/namespaces/null/mine", subresource)); err != nil {
			t.Errorf("update of namespaces %q: error = %v, want none", subresource, err)
		}
		want := strings.TrimSuffix("PUT /api/v1/namespaces/mine/"+subresource, "/")
		if len(*requests) != 1 || (*requests)[0] != want {
			t.Errorf("update of namespaces %q: requests = %v, want %q", subresource, *requests, want)
		}
	}
}

func TestProcessApplicationListReply(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"apiVersion":"v1","kind":"AnswerList","items":[]}`))
	}))
	defer server.Close()
	client, err := dynamic.NewForConfig(&rest.Config{Host: server.URL})
	if err != nil {
		t.Fatal(err)
	}
	center := &Center{dynamicClient: client}
	if _, err := center.ProcessApplication(newApp(t, metaserver.Get, "/apps/v1/deployments/ns/web", "history")); !apierrors.IsInternalError(err) {
		t.Errorf("error = %v, want InternalError", err)
	}
}

// The client joins the parts into a path and cleans it, so ".." names another object than the
// one MetaServer checked the pod's right for. So does an empty part, which it leaves out.
func TestProcessApplicationInvalidPath(t *testing.T) {
	tests := []struct {
		name, key, subresource string
	}{
		{"another namespace", "/core/v1/../mine/other", "secrets"},
		{"the whole collection", "/apps/v1/deployments/mine/web", ".."},
		{"the object itself", "/apps/v1/deployments/mine/web", "."},
		{"another group", "/apps/../policy.kubeedge.io/null/v1alpha1", "serviceaccountaccesses"},
		{"another version", "/../apis/pods/mine/web", "status"},
		{"objects in a namespace", "/core/v1/namespaces/null/other", "configmaps"},
		{"objects in a namespace, another group", "/apps/v1/namespaces/null/other", "deployments"},
		{"no resource", "/apps/v1//ns/deployments", "scale"},
		{"no version", "/apps//deployments/ns/web", "scale"},
		{"a longer path", "/apps/v1/deployments/mine/web", "../../../other/secrets"},
	}
	for _, tt := range tests {
		for _, verb := range append(append([]metaserver.ApplicationVerb{}, readVerbs...), writeVerbs...) {
			center, requests := recordingAPIServer(t)
			_, err := center.ProcessApplication(newApp(t, verb, tt.key, tt.subresource))
			if !apierrors.IsBadRequest(err) {
				t.Errorf("%s, %s: error = %v, want BadRequest", tt.name, verb, err)
			}
			if len(*requests) != 0 {
				t.Errorf("%s, %s reached kube-apiserver: %v", tt.name, verb, *requests)
			}
		}
	}
}

// After a reconnect the edge sends its watches in one message, which does not pass ProcessApplication.
func TestProcessWatchAppChecksRequest(t *testing.T) {
	center, _ := recordingAPIServer(t)
	if err := center.processWatchApp(newApp(t, metaserver.Watch, "/apps/v1/deployments/ns/null", "")); err != nil {
		t.Errorf("watch of deployments: error = %v, want none", err)
	}
	if err := center.processWatchApp(newApp(t, metaserver.Watch, "/apps/v1/deployments/ns/null", "scale")); !apierrors.IsMethodNotSupported(err) {
		t.Errorf("watch of deployments/scale: error = %v, want MethodNotSupported", err)
	}
}

// The client takes the name of a created or updated object from the body, but MetaServer has
// checked the pod's right for the name in the key.
func TestProcessApplicationNameInBody(t *testing.T) {
	const account = "/core/v1/serviceaccounts/ns/allowed"
	tests := []struct {
		verb                   metaserver.ApplicationVerb
		key, subresource, body string
		refused                func(error) bool // nil means that the request passes
	}{
		{metaserver.Create, "/core/v1/configmaps/ns/null", "", "any", nil},
		{metaserver.Create, account, "token", "allowed", nil},
		{metaserver.Create, account, "token", "other", apierrors.IsBadRequest},
		{metaserver.Create, account, "", "other", apierrors.IsMethodNotSupported},
		{metaserver.Create, account, "", "allowed", apierrors.IsMethodNotSupported},
		{metaserver.Update, account, "", "allowed", nil},
		{metaserver.Update, account, "", "other", apierrors.IsBadRequest},
		{metaserver.UpdateStatus, account, "status", "allowed", nil},
		{metaserver.UpdateStatus, account, "status", "other", apierrors.IsBadRequest},
	}
	for _, tt := range tests {
		center, requests := recordingAPIServer(t)
		app := newApp(t, tt.verb, tt.key, tt.subresource)
		app.ReqBody = []byte(`{"apiVersion":"v1","kind":"Object","metadata":{"name":"` + tt.body + `"}}`)
		_, err := center.ProcessApplication(app)
		if tt.refused == nil && (err != nil || len(*requests) != 1) {
			t.Errorf("%s %s %q with %q: error = %v, requests = %v, want one request", tt.verb, tt.key, tt.subresource, tt.body, err, *requests)
		}
		if tt.refused != nil && (!tt.refused(err) || len(*requests) != 0) {
			t.Errorf("%s %s %q with %q: error = %v, requests = %v, want a refusal", tt.verb, tt.key, tt.subresource, tt.body, err, *requests)
		}
	}
}
