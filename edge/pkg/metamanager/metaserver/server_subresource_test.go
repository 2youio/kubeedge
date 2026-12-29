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
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/agiledragon/gomonkey/v2"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"

	beehiveContext "github.com/kubeedge/beehive/pkg/core/context"
	"github.com/kubeedge/beehive/pkg/core/model"
	connect "github.com/kubeedge/kubeedge/edge/pkg/common/cloudconnection"
	v2 "github.com/kubeedge/kubeedge/edge/pkg/metamanager/dao/v2"
	"github.com/kubeedge/kubeedge/edge/pkg/metamanager/metaserver/kubernetes/storage/sqlite/imitator"
	fakeclient "github.com/kubeedge/kubeedge/edge/pkg/metamanager/metaserver/kubernetes/storage/sqlite/imitator/fake"
	pkgmetaserver "github.com/kubeedge/kubeedge/pkg/metaserver"
)

const storedDeployment = `{"apiVersion":"apps/v1","kind":"Deployment","metadata":{"name":"web","namespace":"ns","uid":"uid-web"}}`

// TestSubresourceRequests sends requests through MetaServer's handlers. The node stores the
// Deployment "web", and a request for one of its subresources must neither return it nor touch it.
func TestSubresourceRequests(t *testing.T) {
	const scale = `{"apiVersion":"autoscaling/v1","kind":"Scale","metadata":{"name":"web","namespace":"ns"}}`
	const web = "/apis/apps/v1/namespaces/ns/deployments/web"
	tests := []struct {
		name, method, path string
		cloud              string // the reply; "" means that the cloud does not answer, "404" that it finds nothing, "error" that it fails
		wantCode           int
		wantKind           string
		wantVerb           pkgmetaserver.ApplicationVerb // "" means that nothing is sent to the cloud
		wantStoreUsed      bool
	}{
		{name: "get", method: "GET", path: web, cloud: storedDeployment, wantCode: 200, wantKind: "Deployment", wantVerb: "get", wantStoreUsed: true},
		{name: "get, no cloud", method: "GET", path: web, wantCode: 200, wantKind: "Deployment", wantVerb: "get", wantStoreUsed: true},
		{name: "get scale", method: "GET", path: web + "/scale", cloud: scale, wantCode: 200, wantKind: "Scale", wantVerb: "get"},
		{name: "get scale, no cloud", method: "GET", path: web + "/scale", wantCode: 503, wantKind: "Status", wantVerb: "get"},
		{name: "get scale, not found", method: "GET", path: web + "/scale", cloud: "404", wantCode: 404, wantKind: "Status", wantVerb: "get"},
		{name: "get scale, cloud fails", method: "GET", path: web + "/scale", cloud: "error", wantCode: 503, wantKind: "Status", wantVerb: "get"},
		{name: "get status", method: "GET", path: web + "/status", cloud: storedDeployment, wantCode: 200, wantKind: "Deployment", wantVerb: "get"},
		{name: "list scale", method: "GET", path: "/apis/apps/v1/namespaces/ns/deployments//scale", wantCode: 405, wantKind: "Status"},
		{name: "watch scale", method: "GET", path: "/apis/apps/v1/namespaces/ns/deployments//scale?watch=true", wantCode: 405, wantKind: "Status"},
		{name: "delete", method: "DELETE", path: web, cloud: "{}", wantCode: 200, wantVerb: "delete", wantStoreUsed: true},
		{name: "delete scale", method: "DELETE", path: web + "/scale", cloud: "{}", wantCode: 200, wantVerb: "delete"},
		{name: "delete scale, not found", method: "DELETE", path: web + "/scale", cloud: "404", wantCode: 404, wantKind: "Status", wantVerb: "delete"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var sent pkgmetaserver.Application
			storeUsed := false
			store := fakeclient.Client{
				GetF: func(context.Context, string) (imitator.Resp, error) {
					storeUsed = true
					return imitator.Resp{Kvs: &[]v2.MetaV2{{Value: storedDeployment}}}, nil
				},
				ListF: func(context.Context, string) (imitator.Resp, error) {
					storeUsed = true
					return imitator.Resp{Kvs: &[]v2.MetaV2{{Value: storedDeployment}}}, nil
				},
				InsertOrUpdateObjF: func(context.Context, runtime.Object) error { storeUsed = true; return nil },
				DeleteGoneF:        func(runtime.Object) { storeUsed = true },
			}
			patches := gomonkey.NewPatches()
			defer patches.Reset()
			patches.ApplyFunc(connect.IsConnected, func() bool { return true }).
				ApplyFunc(beehiveContext.SendSync, func(_ string, msg model.Message, _ time.Duration) (model.Message, error) {
					sent = *msg.Content.(*pkgmetaserver.Application)
					return cloudReply(tt.cloud)
				}).
				ApplyGlobalVar(&imitator.DefaultV2Client, store)

			ls := NewMetaServer()
			server := httptest.NewServer(BuildHandlerChain(ls.BuildBasicHandler(), ls))
			defer server.Close()
			req, err := http.NewRequest(tt.method, server.URL+tt.path, nil)
			if err != nil {
				t.Fatal(err)
			}
			resp, err := (&http.Client{Timeout: 5 * time.Second}).Do(req)
			if err != nil {
				t.Fatal(err)
			}
			defer resp.Body.Close()
			var body struct{ Kind string }
			if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
				t.Fatal(err)
			}

			if resp.StatusCode != tt.wantCode || body.Kind != tt.wantKind {
				t.Errorf("answer = %d %s, want %d %s", resp.StatusCode, body.Kind, tt.wantCode, tt.wantKind)
			}
			if sent.Verb != tt.wantVerb {
				t.Errorf("sent to the cloud: %q, want %q", sent.Verb, tt.wantVerb)
			}
			if storeUsed != tt.wantStoreUsed {
				t.Errorf("used the objects stored on the node: %v, want %v", storeUsed, tt.wantStoreUsed)
			}
		})
	}
}

func cloudReply(reply string) (model.Message, error) {
	app := pkgmetaserver.Application{Status: pkgmetaserver.Approved, RespBody: []byte(reply)}
	switch reply {
	case "":
		return model.Message{}, errors.New("timeout")
	case "404":
		app.Status, app.RespBody = pkgmetaserver.Rejected, nil
		app.Error = *apierrors.NewNotFound(schema.GroupResource{Group: "apps", Resource: "deployments"}, "web")
	}
	if reply == "error" {
		app.Status, app.RespBody, app.Reason = pkgmetaserver.Rejected, nil, "connection refused"
	}
	content, err := json.Marshal(app)
	return model.Message{Content: content}, err
}
