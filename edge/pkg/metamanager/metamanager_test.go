/*
Copyright 2018 The KubeEdge Authors.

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

package metamanager

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/beego/beego/v2/client/orm"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	coordinationv1 "k8s.io/api/coordination/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"

	"github.com/kubeedge/beehive/pkg/common"
	"github.com/kubeedge/beehive/pkg/core"
	beehiveContext "github.com/kubeedge/beehive/pkg/core/context"
	"github.com/kubeedge/beehive/pkg/core/model"
	"github.com/kubeedge/kubeedge/common/types"
	connect "github.com/kubeedge/kubeedge/edge/pkg/common/cloudconnection"
	"github.com/kubeedge/kubeedge/edge/pkg/common/dbm"
	commodule "github.com/kubeedge/kubeedge/edge/pkg/common/modules"
	metamanagerconfig "github.com/kubeedge/kubeedge/edge/pkg/metamanager/config"
	"github.com/kubeedge/kubeedge/edge/pkg/metamanager/dao"
	v2 "github.com/kubeedge/kubeedge/edge/pkg/metamanager/dao/v2"
	"github.com/kubeedge/kubeedge/edge/pkg/metamanager/metaserver/kubernetes/storage/sqlite/imitator"
	"github.com/kubeedge/kubeedge/pkg/metaserver"
)

// metaModule is metamanager implementation of Module interface
var metaModule core.Module

func init() {
	beehiveContext.InitContext([]string{common.MsgCtxTypeChannel})
	add := &common.ModuleInfo{
		ModuleName: commodule.MetaManagerModuleName,
		ModuleType: common.MsgCtxTypeChannel,
	}
	beehiveContext.AddModule(add)
}

func TestNameAndGroup(t *testing.T) {
	modules := core.GetModules()
	core.Register(&metaManager{enable: true})
	for name, module := range modules {
		if name == commodule.MetaManagerModuleName {
			metaModule = module.GetModule()
			break
		}
	}
	t.Run("TestNameAndGroup", func(t *testing.T) {
		if metaModule == nil {
			t.Errorf("failed to register to beehive")
			return
		}
		if commodule.MetaManagerModuleName != metaModule.Name() {
			t.Errorf("Name of module is not correct wanted: %v and got: %v", commodule.MetaManagerModuleName, metaModule.Name())
			return
		}
		if commodule.MetaGroup != metaModule.Group() {
			t.Errorf("Group of module is not correct wanted: %v and got: %v", commodule.MetaGroup, metaModule.Group())
		}
	})
}

func TestProcessRemoteReplies(t *testing.T) {
	orm.RegisterModel(new(dao.Meta), new(v2.MetaV2))
	dbm.InitDBConfig("sqlite3", "default", filepath.Join(t.TempDir(), "edgecore.db"))
	const cloud = "testcloud"
	for _, module := range []string{cloud, commodule.EdgedModuleName} {
		beehiveContext.AddModule(&common.ModuleInfo{ModuleName: module, ModuleType: common.MsgCtxTypeChannel})
	}
	replies := make(chan model.Message, 64)
	receiverDone := make(chan struct{})
	t.Cleanup(func() {
		beehiveContext.Cleanup(cloud)
		beehiveContext.Cleanup(commodule.EdgedModuleName)
		<-receiverDone
	})
	go func() {
		defer close(receiverDone)
		for {
			msg, err := beehiveContext.Receive(commodule.EdgedModuleName)
			if err != nil {
				return
			}
			replies <- msg
		}
	}()
	sendModule, queryTimeout := metamanagerconfig.Config.ContextSendModule, metamanagerconfig.Config.RemoteQueryTimeout
	sendGroup := metamanagerconfig.Config.ContextSendGroup
	t.Cleanup(func() {
		metamanagerconfig.Config.ContextSendModule, metamanagerconfig.Config.RemoteQueryTimeout = sendModule, queryTimeout
		metamanagerconfig.Config.ContextSendGroup = sendGroup
	})
	metamanagerconfig.Config.ContextSendGroup = "testhub"
	metamanagerconfig.Config.ContextSendModule = cloud
	metamanagerconfig.Config.RemoteQueryTimeout = 1
	m := &metaManager{enable: true}

	request := func(t *testing.T, resource, operation string, reply interface{}) model.Message {
		t.Helper()
		answered := make(chan struct{})
		defer close(answered)
		go func() {
			req, err := beehiveContext.Receive(cloud)
			if err != nil {
				return
			}
			resp := model.NewMessage(req.GetID()).
				BuildRouter("edgecontroller", "resource", req.GetResource(), model.ResponseOperation).
				FillBody(reply)
			// SendResp drops a reply sent before SendSync waits for it, so resend until the caller is answered.
			for {
				beehiveContext.SendResp(*resp)
				select {
				case <-answered:
					return
				case <-time.After(10 * time.Millisecond):
				}
			}
		}()

		req := model.NewMessage("").BuildRouter(commodule.EdgedModuleName, commodule.MetaGroup, resource, operation)
		m.processRemote(*req)
		timeout := time.After(3 * time.Second)
		for {
			select {
			case resp := <-replies:
				if resp.GetParentID() == req.GetID() {
					return resp
				}
			case <-timeout:
				t.Fatal("the caller got no reply")
			}
		}
	}

	pvResource := "default/persistentvolume/pv-remote"
	leaseResource := "kube-node-lease/lease/node-remote"
	t.Cleanup(func() {
		require.NoError(t, dao.DeleteMetaByKey(pvResource))
		require.NoError(t, dao.DeleteMetaByKey(leaseResource))
	})
	pv := map[string]interface{}{"kind": "PersistentVolume", "apiVersion": "v1", "metadata": map[string]interface{}{"name": "pv-remote"}}
	lease := &coordinationv1.Lease{ObjectMeta: metav1.ObjectMeta{Name: "node-remote", Namespace: "kube-node-lease"}}
	pvs := schema.GroupResource{Resource: "persistentvolumes"}
	leases := schema.GroupResource{Group: "coordination.k8s.io", Resource: "leases"}
	notFound := apierrors.NewNotFound(pvs, "pv-remote")

	cases := []struct {
		name      string
		resource  string
		operation string
		reply     interface{}
		cached    interface{}
	}{
		{"object", pvResource, model.QueryOperation, pv, pv},
		{"api error", pvResource, model.QueryOperation, apierrors.NewForbidden(pvs, "pv-remote", errors.New("denied")), nil},
		{"non-api error", pvResource, model.QueryOperation, &url.Error{Op: "Get", URL: "https://apiserver", Err: errors.New("refused")}, nil},
		{"text error", leaseResource, model.InsertOperation, "unmarshal message content failed", nil},
		{"acknowledgement", leaseResource, model.UpdateOperation, "OK", nil},
		{"not found", pvResource, model.QueryOperation, notFound, notFound},
		{"object response", leaseResource, model.InsertOperation, &types.ObjectResp{Object: lease}, lease},
		{"object response error", leaseResource, model.InsertOperation, &types.ObjectResp{Err: apierrors.NewConflict(leases, "node-remote", errors.New("changed"))}, nil},
	}
	for _, tc := range cases {
		raw, err := json.Marshal(tc.reply)
		require.NoError(t, err)
		var decoded interface{}
		require.NoError(t, json.Unmarshal(raw, &decoded))
		if text, ok := tc.reply.(string); ok {
			raw = []byte(text)
		}
		// The cloud's reply arrives decoded from JSON over WebSocket and as raw bytes over QUIC.
		for transport, content := range map[string]interface{}{"websocket": decoded, "quic": raw} {
			t.Run(tc.name+" over "+transport, func(t *testing.T) {
				const old = `{"old":true}`
				require.NoError(t, dao.InsertOrUpdate(&dao.Meta{Key: tc.resource, Type: strings.Split(tc.resource, "/")[1], Value: old}))

				resp := request(t, tc.resource, tc.operation, content)
				assert.Equal(t, model.ResponseOperation, resp.GetOperation())
				assert.Equal(t, content, resp.GetContent())

				want := []byte(old)
				if tc.cached != nil {
					want, err = json.Marshal(tc.cached)
					require.NoError(t, err)
				}
				metas, err := dao.QueryMeta("key", tc.resource)
				require.NoError(t, err)
				require.Len(t, *metas, 1)
				assert.JSONEq(t, string(want), (*metas)[0])
			})
		}
	}

	// cloudhub takes the reply for a delivery, so a watch gets this version from nowhere else.
	t.Run("the reply reaches the watches", func(t *testing.T) {
		const key = "/core/v1/configmaps/default/mounted"
		configMap := func(rv string) map[string]interface{} {
			return map[string]interface{}{"kind": "ConfigMap", "apiVersion": "v1", "metadata": map[string]interface{}{
				"name": "mounted", "namespace": "default", "uid": "uid-1", "resourceVersion": rv}}
		}
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		events := imitator.DefaultV2Client.Watch(ctx, "/core/v1/configmaps/default", 100)
		got := make(chan string, 10)
		go func() {
			for e := range events {
				got <- string(e.Type) + " " + e.Object.(*unstructured.Unstructured).GetResourceVersion()
			}
		}()
		for _, step := range []struct{ reply, stored, event string }{
			{"5", "5", "ADDED 5"},
			{"5", "5", ""}, // edged asks again and again
			{"7", "7", "ADDED 7"},
			{"6", "7", ""}, // from an informer that lags behind
		} {
			request(t, "default/configmap/mounted", model.QueryOperation, configMap(step.reply))
			rows, err := v2.RawMetaByGVRNN(metaserver.ParseKey(key))
			require.NoError(t, err)
			require.Len(t, *rows, 1)
			assert.Equal(t, step.stored, fmt.Sprint((*rows)[0].ResourceVersion))
			event := ""
			select {
			case event = <-got:
			case <-time.After(200 * time.Millisecond):
			}
			assert.Equal(t, step.event, event)
		}
	})

	t.Run("cache write failure", func(t *testing.T) {
		_, err := dbm.DBAccess.Raw("CREATE TRIGGER remote_write_failure BEFORE INSERT ON meta WHEN NEW.key = '" + pvResource + "' BEGIN SELECT RAISE(ABORT, 'write failed'); END").Exec()
		require.NoError(t, err)
		t.Cleanup(func() {
			_, err := dbm.DBAccess.Raw("DROP TRIGGER remote_write_failure").Exec()
			require.NoError(t, err)
		})

		resp := request(t, pvResource, model.QueryOperation, pv)
		assert.Equal(t, model.ResponseErrorOperation, resp.GetOperation())
	})

	t.Run("request failure", func(t *testing.T) {
		metamanagerconfig.Config.ContextSendModule = "no-such-module"
		defer func() { metamanagerconfig.Config.ContextSendModule = cloud }()
		req := model.NewMessage("").BuildRouter(commodule.EdgedModuleName, commodule.MetaGroup, pvResource, model.QueryOperation)
		m.processRemote(*req)
		select {
		case resp := <-replies:
			assert.Equal(t, model.ResponseErrorOperation, resp.GetOperation())
			assert.Equal(t, req.GetID(), resp.GetParentID())
		case <-time.After(5 * time.Second):
			t.Fatal("the caller got no reply")
		}
	})

	t.Run("the replies stored before an upgrade", func(t *testing.T) {
		secret := func(name, rv string) string {
			return fmt.Sprintf(`{"kind":"Secret","apiVersion":"v1","metadata":{"name":%q,"namespace":"default","uid":"uid-%s","resourceVersion":%q}}`, name, name, rv)
		}
		rowsOf := func(name string) (got []string) {
			rows, err := v2.RawMetaByGVRNN(metaserver.ParseKey("/core/v1/secrets/default/" + name))
			require.NoError(t, err)
			for _, r := range *rows {
				got = append(got, fmt.Sprint(r.ResourceVersion))
			}
			return got
		}
		for name, value := range map[string]string{"hidden": secret("hidden", "5"), "deleted": secret("deleted", "5"),
			"a-refused": secret("a-refused", "5"), "known": secret("known", "5"), "absent": `{"ErrStatus":{"code":404}}`} {
			key := "default/secret/" + name
			require.NoError(t, dao.InsertOrUpdate(&dao.Meta{Key: key, Type: model.ResourceTypeSecret, Value: value}))
			t.Cleanup(func() { require.NoError(t, dao.DeleteMetaByKey(key)) })
		}
		known := new(unstructured.Unstructured)
		require.NoError(t, json.Unmarshal([]byte(secret("known", "5")), &known.Object))
		require.NoError(t, imitator.DefaultV2Client.StoreNewer(known))

		// Last, because the requests above leave acknowledgements that nobody would read.
		beehiveContext.AddModuleGroup(cloud, "testhub")
		connected := connect.IsConnected()
		connect.SetConnected(false)
		t.Cleanup(func() { connect.SetConnected(connected) })
		finished := make(chan struct{})
		ask := func() {
			m.askForEarlierReplies(beehiveContext.Done(), 20*time.Millisecond)
			finished <- struct{}{}
		}
		go ask()
		time.Sleep(100 * time.Millisecond)
		assert.Empty(t, rowsOf("hidden"), "asked while offline")
		connect.SetConnected(true)

		acks := 0
		asked := map[string]int{}
		for running := true; running; {
			req, err := beehiveContext.Receive(cloud)
			require.NoError(t, err)
			if req.GetOperation() != model.QueryOperation {
				assert.Equal(t, OK, req.GetContent())
				acks++
			} else {
				asked[strings.TrimPrefix(req.GetResource(), "default/secret/")]++
				resp := model.NewMessage(req.GetID()).BuildRouter("edgecontroller", "resource", req.GetResource(), model.ResponseOperation)
				switch {
				case strings.HasSuffix(req.GetResource(), "/hidden"):
					resp.FillBody([]byte(secret("hidden", "7")))
				case strings.HasSuffix(req.GetResource(), "/deleted"):
					resp.FillBody(apierrors.NewNotFound(schema.GroupResource{Resource: "secrets"}, "deleted"))
				}
				for wait := 0; wait < 20 && resp.GetContent() != nil; wait++ {
					beehiveContext.SendResp(*resp)
					time.Sleep(5 * time.Millisecond)
				}
			}
			// The third round ends with the acknowledgement for "deleted" or with "a-refused".
			running = asked["a-refused"] < 3 || asked["deleted"] < 3 || acks < 4
		}
		select {
		case <-finished:
		case <-time.After(5 * time.Second):
			t.Fatal("it never gives up")
		}
		assert.Equal(t, map[string]int{"hidden": 1, "deleted": 3, "a-refused": 3}, asked)
		assert.Equal(t, 4, acks)
		assert.Equal(t, []string{"7"}, rowsOf("hidden"))
		assert.Empty(t, rowsOf("deleted"))
		metas, err := dao.QueryMeta("key", "default/secret/deleted")
		require.NoError(t, err)
		assert.Equal(t, []string{secret("deleted", "5")}, *metas, "edged lost its copy")

		// A NotFound alone is asked about again too: cloudcore may have just started.
		require.NoError(t, dao.DeleteMetaByKey("default/secret/a-refused"))
		go ask()
		for i := 0; i < 3; i++ {
			req, err := beehiveContext.Receive(cloud)
			require.NoError(t, err)
			assert.Equal(t, "default/secret/deleted", req.GetResource())
			resp := model.NewMessage(req.GetID()).BuildRouter("edgecontroller", "resource", req.GetResource(), model.ResponseOperation).
				FillBody(apierrors.NewNotFound(schema.GroupResource{Resource: "secrets"}, "deleted"))
			for wait := 0; wait < 20; wait++ {
				beehiveContext.SendResp(*resp)
				time.Sleep(5 * time.Millisecond)
			}
			ack, err := beehiveContext.Receive(cloud)
			require.NoError(t, err)
			assert.Equal(t, OK, ack.GetContent())
		}
		select {
		case <-finished:
		case <-time.After(5 * time.Second):
			t.Fatal("it never gives up")
		}
	})
}
