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

package agent

import (
	"testing"
	"time"

	"github.com/agiledragon/gomonkey/v2"
	"k8s.io/client-go/util/workqueue"

	beehiveContext "github.com/kubeedge/beehive/pkg/core/context"
	"github.com/kubeedge/beehive/pkg/core/model"
	connect "github.com/kubeedge/kubeedge/edge/pkg/common/cloudconnection"
	"github.com/kubeedge/kubeedge/pkg/metaserver"
)

// startSyncAgent runs an agent that holds one open watch, with short delays. Each sync of that
// watch arrives in the returned channel, and is answered with the refused watches that answer returns.
func startSyncAgent(t *testing.T, answer func() map[string]metaserver.Application) (*Agent, <-chan map[string]metaserver.Application) {
	delay, spread, refusedDelay := reconnectSyncDelay, reconnectSyncSpread, minRefusedDelay
	reconnectSyncDelay, reconnectSyncSpread, minRefusedDelay = time.Millisecond, time.Millisecond, time.Millisecond
	syncs := make(chan map[string]metaserver.Application, 100)
	patch := gomonkey.ApplyFunc(beehiveContext.SendSync,
		func(module string, message model.Message, _ time.Duration) (model.Message, error) {
			watches := message.Content.(map[string]metaserver.Application)
			if _, ok := watches["held"]; !ok { // from an agent that another test left running
				return *model.NewMessage("").SetRoute(module, module).FillBody(noFailures()), nil
			}
			syncs <- watches
			return *model.NewMessage("").SetRoute(module, module).FillBody(answer()), nil
		})
	a := &Agent{watchSyncQueue: workqueue.NewRateLimitingQueue(
		workqueue.NewItemExponentialFailureRateLimiter(time.Millisecond, time.Millisecond))}
	app, err := metaserver.NewApplication("/core/v1/configmaps/null/null", metaserver.Watch, testNodeName, "", nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	app.ID = "held"
	a.Applications.Store(app.ID, app)
	done := make(chan struct{})
	go func() {
		defer close(done)
		a.watchSync()
	}()
	t.Cleanup(func() {
		a.watchSyncQueue.ShutDown()
		<-done
		patch.Reset()
		connect.SetConnected(false)
		reconnectSyncDelay, reconnectSyncSpread, minRefusedDelay = delay, spread, refusedDelay
	})
	return a, syncs
}

func noFailures() map[string]metaserver.Application { return map[string]metaserver.Application{} }

func waitSync(t *testing.T, syncs <-chan map[string]metaserver.Application) {
	t.Helper()
	select {
	case <-syncs:
	case <-time.After(5 * time.Second):
		t.Fatal("the open watch was not sent to the cloud")
	}
}

func expectNoSync(t *testing.T, syncs <-chan map[string]metaserver.Application) {
	t.Helper()
	select {
	case watches := <-syncs:
		t.Fatalf("unexpected watch sync: %v", watches)
	case <-time.After(200 * time.Millisecond):
	}
}

// A restarted cloudcore has lost its listeners, so an open watch must be sent to it again although
// no watch closes on the node (KEDEV-1280).
func TestReconnectSyncsOpenWatches(t *testing.T) {
	a, syncs := startSyncAgent(t, noFailures)
	connect.SetConnected(true)
	a.OnCloudConnected()
	waitSync(t, syncs)
	expectNoSync(t, syncs)
}

func refused() map[string]metaserver.Application {
	return map[string]metaserver.Application{"held": {ID: "held", Status: metaserver.Rejected, Reason: "not synced"}}
}

// Right after a restart cloudcore refuses a watch whose informer has not synced yet.
func TestWatchSyncRetriesRefusedWatches(t *testing.T) {
	calls := 0
	a, syncs := startSyncAgent(t, func() map[string]metaserver.Application {
		if calls++; calls < 3 {
			return refused()
		}
		return noFailures()
	})
	connect.SetConnected(true)
	a.OnCloudConnected()
	for i := 0; i < 3; i++ {
		waitSync(t, syncs)
	}
	expectNoSync(t, syncs)
}

// A refusal can last, and cloudcore serves the syncs of all nodes in turn, so they get rare.
func TestWatchSyncOfRefusedWatchSlowsDown(t *testing.T) {
	a, syncs := startSyncAgent(t, refused)
	connect.SetConnected(true)
	a.OnCloudConnected()
	time.Sleep(time.Second)
	// The delay doubles from 1 ms, so about 10 fit into the second.
	if n := len(syncs); n < 3 || n > 20 {
		t.Errorf("%d syncs in the first second", n)
	}
	for len(syncs) > 0 {
		<-syncs
	}
	// A new connection may lead to another cloudcore, so it starts over.
	a.OnCloudConnected()
	for i := 0; i < 3; i++ {
		waitSync(t, syncs)
	}
}

// A watch that has closed, or failed to open, needs no listener, but it stays in Applications for some minutes.
func TestWatchSyncIgnoresRefusedClosedWatch(t *testing.T) {
	a, syncs := startSyncAgent(t, refused)
	app, _ := a.Applications.Load("held")
	app.(*metaserver.Application).Close()
	connect.SetConnected(true)
	a.OnCloudConnected()
	waitSync(t, syncs)
	expectNoSync(t, syncs)
}

// Messages sent without a connection pile up in edgehub, and all go out on the reconnect.
func TestNoWatchSyncOffline(t *testing.T) {
	a, syncs := startSyncAgent(t, noFailures)
	connect.SetConnected(false)
	a.CloseApplication("closed")
	expectNoSync(t, syncs)
	connect.SetConnected(true)
	a.OnCloudConnected()
	waitSync(t, syncs)
}
