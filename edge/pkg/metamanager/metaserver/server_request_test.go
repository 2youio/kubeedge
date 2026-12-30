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

package metaserver

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/agiledragon/gomonkey/v2"
	"k8s.io/apimachinery/pkg/runtime"

	beehiveContext "github.com/kubeedge/beehive/pkg/core/context"
	"github.com/kubeedge/beehive/pkg/core/model"
	"github.com/kubeedge/kubeedge/common/types"
	connect "github.com/kubeedge/kubeedge/edge/pkg/common/cloudconnection"
	v2 "github.com/kubeedge/kubeedge/edge/pkg/metamanager/dao/v2"
	"github.com/kubeedge/kubeedge/edge/pkg/metamanager/metaserver/common"
	"github.com/kubeedge/kubeedge/edge/pkg/metamanager/metaserver/handlerfactory"
	"github.com/kubeedge/kubeedge/edge/pkg/metamanager/metaserver/kubernetes/storage"
	"github.com/kubeedge/kubeedge/edge/pkg/metamanager/metaserver/kubernetes/storage/sqlite/imitator"
	fakeclient "github.com/kubeedge/kubeedge/edge/pkg/metamanager/metaserver/kubernetes/storage/sqlite/imitator/fake"
	pkgmetaserver "github.com/kubeedge/kubeedge/pkg/metaserver"
)

// TestRequestIsWhatWasAuthorized sends requests through MetaServer's handlers and records what
// is carried out. RBAC sees only the path, so nothing may be done that the path does not say.
func TestRequestIsWhatWasAuthorized(t *testing.T) {
	const (
		mine      = "/api/v1/namespaces/mine/"
		deviceURL = "/apis/devices.kubeedge.io/v1beta1/namespaces/mine/devices/d1"
	)
	object := func(kind, name string) string {
		return `{"apiVersion":"v1","kind":"` + kind + `","metadata":{"name":"` + name + `"}}`
	}
	in := func(apiVersion, object string) string {
		return strings.Replace(object, `"v1"`, `"`+apiVersion+`"`, 1)
	}
	device := func(namespace, name string) string {
		return `{"metadata":{"namespace":"` + namespace + `","name":"` + name + `"}}`
	}
	tests := []struct {
		method, path, body string
		code               int
		done               string // "" means that nothing is carried out
	}{
		// Namespace objects
		{"GET", "/api/v1/namespaces", "", 200, "list /core/v1/namespaces/null/null"},
		{"GET", "/api/v1/namespaces/mine", "", 200, "get /core/v1/namespaces/null/mine"},
		{"DELETE", "/api/v1/namespaces/mine", "", 200, "delete /core/v1/namespaces/null/mine"},
		{"PUT", "/api/v1/namespaces/mine/status", object("Namespace", "mine"), 200, "updatestatus /core/v1/namespaces/null/mine status"},
		{"POST", "/api/v1/namespaces", object("Namespace", "new"), 201, "create /core/v1/namespaces/null/null"},
		{"GET", mine + "namespaces", "", 404, ""},
		{"GET", mine + "namespaces?watch=true", "", 404, ""},
		{"GET", mine + "namespaces/other", "", 404, ""},
		{"DELETE", mine + "namespaces/other", "", 404, ""},
		{"PATCH", mine + "namespaces/other", `{}`, 404, ""},
		{"PUT", mine + "namespaces/other", object("Namespace", "other"), 404, ""},
		{"PUT", mine + "namespaces/other/status", object("Namespace", "other"), 404, ""},
		{"POST", mine + "namespaces", object("Namespace", "other"), 404, ""},
		{"GET", "/api/v1/watch/namespaces/mine/namespaces/other", "", 404, ""},
		// the name in the body
		{"POST", mine + "configmaps", object("ConfigMap", "any"), 201, "create /core/v1/configmaps/mine/null"},
		{"POST", mine + "configmaps/allowed", object("ConfigMap", "other"), 405, ""},
		{"POST", "/api/v1/namespaces/mine", object("Namespace", "other"), 405, ""},
		{"POST", mine + "serviceaccounts/allowed/token", object("TokenRequest", "allowed"), 201, "create /core/v1/serviceaccounts/mine/allowed token"},
		{"POST", mine + "serviceaccounts/allowed/token", object("TokenRequest", "other"), 400, ""},
		{"PUT", mine + "configmaps/allowed", object("ConfigMap", "other"), 400, ""},
		// MetaServer's own actions
		{"POST", mine + "pods/p/exec?command=id", "", 200, "exec mine/p"},
		{"POST", "/apis/apps/v1/namespaces/mine/deployments/p/exec", in("apps/v1", object("Object", "p")), 201, "create /apps/v1/deployments/mine/p exec"},
		{"POST", "/apis/example.com/v1/namespaces/mine/pods/p/exec", in("example.com/v1", object("Object", "p")), 201, "create /example.com/v1/pods/mine/p exec"},
		{"POST", mine + "pods/restart/exec", "", 200, "exec mine/restart"},
		{"GET", mine + "pods/p/log", "", 200, "log mine/p"},
		{"GET", "/apis/apps/v1/namespaces/mine/deployments/p/log", "", 200, "get /apps/v1/deployments/mine/p log"},
		{"POST", mine + "pods/restart", `["p"]`, 200, "restart mine/p"},
		{"POST", mine + "configmaps/restart", `["p"]`, 405, ""},
		{"POST", mine + "pods/restart/status", object("Pod", "restart"), 201, "create /core/v1/pods/mine/restart status"},
		{"POST", "/api/v1/taskupgrade/confirm-upgrade", "", 200, "confirm-upgrade"},
		{"POST", mine + "taskupgrade/confirm-upgrade", "", 405, ""},
		{"POST", mine + "configmaps/confirm-upgrade", "", 405, ""},
		{"POST", "/api/v1/nodes/unhold-upgrade", "n", 200, "unhold node"},
		{"POST", mine + "nodes/unhold-upgrade", "n", 405, ""},
		{"POST", mine + "pods/unhold-upgrade", "other/p", 400, ""},
		// what "null" and "core" stand for in a key
		{"GET", "/api/v1/namespaces/null/secrets", "", 400, ""},
		{"GET", "/api/v1/namespaces/null", "", 400, ""},
		{"GET", mine + "secrets/null", "", 400, ""},
		{"GET", "/apis/core/v1/namespaces/mine/secrets/s", "", 404, ""},
		// a path with an empty part
		{"GET", "/api//namespaces/mine/////x", "", 404, ""},
		{"GET", "/api//watch/namespaces/mine//db", "", 404, ""},
		{"GET", "/api/v1/namespaces/mine//x", "", 404, ""},
		{"GET", "/apis//v1/namespaces/mine/secrets", "", 404, ""},
		// devices
		{"PUT", deviceURL, device("mine", "d1"), 200, "device mine/d1"},
		{"PUT", deviceURL, device("other", "d1"), 400, ""},
		{"PUT", deviceURL, device("mine", "d2"), 400, ""},
		{"PUT", deviceURL, "null", 400, ""},
		{"PUT", "/apis/example.com/v1/namespaces/mine/devices/d1", in("example.com/v1", object("Device", "d1")), 200, "update /example.com/v1/devices/mine/d1"},
		{"PUT", deviceURL + "/status", in("devices.kubeedge.io/v1beta1", object("Device", "d1")), 200, "updatestatus /devices.kubeedge.io/v1beta1/devices/mine/d1 status"},
	}
	for _, tt := range tests {
		t.Run(tt.method+" "+tt.path, func(t *testing.T) {
			var done []string
			action := func(name string) func(*handlerfactory.Factory) http.Handler {
				return func(*handlerfactory.Factory) http.Handler {
					return http.HandlerFunc(func(http.ResponseWriter, *http.Request) { done = append(done, name) })
				}
			}
			patches := gomonkey.NewPatches()
			defer patches.Reset()
			patches.ApplyFunc(connect.IsConnected, func() bool { return true }).
				ApplyFunc(beehiveContext.SendSync, func(_ string, msg model.Message, _ time.Duration) (model.Message, error) {
					switch content := msg.Content.(type) {
					case *pkgmetaserver.Application:
						done = append(done, strings.TrimSpace(string(content.Verb)+" "+content.Key+" "+content.Subresource))
						return cloudReply(storedDeployment)
					default:
						done = append(done, "device "+strings.TrimSuffix(msg.GetResource(), "/device/updated")+"/d1")
						return model.Message{Content: []byte("{}")}, nil
					}
				}).
				ApplyMethod(reflect.TypeOf(&handlerfactory.Factory{}), "ConfirmUpgrade", action("confirm-upgrade")).
				ApplyMethod(reflect.TypeOf(&handlerfactory.Factory{}), "UnholdUpgradeNode", action("unhold node")).
				ApplyMethod(reflect.TypeOf(&storage.REST{}), "Exec", func(_ *storage.REST, _ context.Context, info common.ExecInfo) (*types.ExecResponse, http.Handler) {
					done = append(done, "exec "+info.Namespace+"/"+info.PodName)
					return &types.ExecResponse{}, nil
				}).
				ApplyMethod(reflect.TypeOf(&storage.REST{}), "Logs", func(_ *storage.REST, _ context.Context, info common.LogsInfo) (*types.LogsResponse, *http.Response) {
					done = append(done, "log "+info.Namespace+"/"+info.PodName)
					return &types.LogsResponse{}, &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(""))}
				}).
				ApplyMethod(reflect.TypeOf(&storage.REST{}), "Restart", func(_ *storage.REST, _ context.Context, info common.RestartInfo) *types.RestartResponse {
					done = append(done, "restart "+info.Namespace+"/"+strings.Join(info.PodNames, ","))
					return &types.RestartResponse{}
				}).
				ApplyGlobalVar(&imitator.DefaultV2Client, fakeclient.Client{
					GetF:               func(context.Context, string) (imitator.Resp, error) { return imitator.Resp{Kvs: &[]v2.MetaV2{}}, nil },
					InsertOrUpdateObjF: func(context.Context, runtime.Object) error { return nil },
					DeleteGoneF:        func(runtime.Object) {},
				})

			ls := NewMetaServer()
			server := httptest.NewServer(BuildHandlerChain(ls.BuildBasicHandler(), ls))
			defer server.Close()
			req, err := http.NewRequest(tt.method, server.URL+tt.path, strings.NewReader(tt.body))
			if err != nil {
				t.Fatal(err)
			}
			req.Header.Set("Content-Type", "application/json")
			if tt.method == http.MethodPatch {
				req.Header.Set("Content-Type", "application/merge-patch+json")
			}
			resp, err := (&http.Client{Timeout: 5 * time.Second}).Do(req)
			if err != nil {
				t.Fatal(err)
			}
			defer resp.Body.Close()
			body, _ := io.ReadAll(resp.Body)
			if resp.StatusCode != tt.code {
				t.Errorf("answer = %d %s, want %d", resp.StatusCode, body, tt.code)
			}
			if got := strings.Join(done, "; "); got != tt.done {
				t.Errorf("carried out %q, want %q", got, tt.done)
			}
		})
	}
}

// A watch may also be asked for by the path alone. RBAC is then asked about a watch.
func TestWatchByPath(t *testing.T) {
	for path, want := range map[string]string{
		"/api/v1/watch/namespaces/mine/secrets":      "watch",
		"/api/v1/namespaces/mine/secrets?watch=true": "watch",
		"/api/v1/namespaces/mine/secrets":            "list",
	} {
		patches := gomonkey.NewPatches()
		got := ""
		answer := func(verb string) func(*handlerfactory.Factory) http.Handler {
			return func(*handlerfactory.Factory) http.Handler {
				return http.HandlerFunc(func(http.ResponseWriter, *http.Request) { got = verb })
			}
		}
		patches.ApplyMethod(reflect.TypeOf(&handlerfactory.Factory{}), "List", answer("list")).
			ApplyMethod(reflect.TypeOf(&handlerfactory.Factory{}), "Watch", answer("watch"))
		ls := NewMetaServer()
		BuildHandlerChain(ls.BuildBasicHandler(), ls).ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, path, nil))
		patches.Reset()
		if got != want {
			t.Errorf("GET %s is carried out as %q, want %q", path, got, want)
		}
	}
}
