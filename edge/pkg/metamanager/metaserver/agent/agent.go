/*
Copyright 2021 The KubeEdge Authors.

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
	"context"
	"errors"
	"fmt"
	"math/rand"
	"sync"
	"sync/atomic"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/wait"
	apirequest "k8s.io/apiserver/pkg/endpoints/request"
	"k8s.io/client-go/util/workqueue"
	"k8s.io/klog/v2"

	beehiveContext "github.com/kubeedge/beehive/pkg/core/context"
	"github.com/kubeedge/beehive/pkg/core/model"
	"github.com/kubeedge/kubeedge/cloud/pkg/common/modules"
	connect "github.com/kubeedge/kubeedge/edge/pkg/common/cloudconnection"
	edgemodule "github.com/kubeedge/kubeedge/edge/pkg/common/modules"
	metaserverconfig "github.com/kubeedge/kubeedge/edge/pkg/metamanager/metaserver/config"
	"github.com/kubeedge/kubeedge/pkg/metaserver"
)

const watchSyncKey = "SyncWatchApp"

var (
	// reconnectSyncDelay leaves cloudhub time to set up the message pool of the new connection.
	// It drops what it queued for the node before that, and synccontroller sends it later.
	reconnectSyncDelay = time.Second
	// reconnectSyncSpread is the most that is added to it at random, because after a cloudcore
	// restart all nodes connect at once and cloudcore serves their syncs in turn.
	reconnectSyncSpread = 5 * time.Second
	// A sync is repeated while the cloud refuses a watch, as it does until the informer of the
	// watch has synced. Some refusals last, and cloudcore serves the syncs of all nodes in turn, so
	// the delay grows with the time since the first refusal, between these two.
	minRefusedDelay, maxRefusedDelay = 5 * time.Second, 30 * time.Minute
)

var errWatchesRefused = errors.New("the cloud refused some watches")

var DefaultAgent = NewApplicationAgent()

// Agent used for generating application and do apply
type Agent struct {
	// Applications stores the watch applications. Other requests are never shared.
	Applications sync.Map
	// watchSyncQueue store the watch request sync message
	watchSyncQueue workqueue.RateLimitingInterface
	// refusedSince is when the cloud first refused a watch in a sync, or nil if it accepted all of
	// them in the last one or there is a new connection since.
	refusedSince atomic.Pointer[time.Time]
}

// NewApplicationAgent create edge agent for list/watch
func NewApplicationAgent() *Agent {
	defaultAgent := &Agent{
		watchSyncQueue: workqueue.NewRateLimitingQueue(
			workqueue.NewItemExponentialFailureRateLimiter(5*time.Second, 2*time.Minute)),
	}

	go wait.Until(func() {
		defaultAgent.GC()
	}, time.Minute*5, beehiveContext.Done())

	go defaultAgent.watchSync()

	return defaultAgent
}

func (a *Agent) Generate(ctx context.Context, verb metaserver.ApplicationVerb, option interface{}, obj runtime.Object) (*metaserver.Application, error) {
	// If the connection is lost between EdgeCore and CloudCore, we do not generate
	// the application since we can not send the application to the CloudCore
	if !connect.IsConnected() {
		return nil, connect.ErrConnectionLost
	}

	key, err := metaserver.KeyFuncReq(ctx, "")
	if err != nil {
		return nil, err
	}

	info, _ := apirequest.RequestInfoFrom(ctx)

	app, err := metaserver.NewApplication(key, verb, metaserverconfig.Config.NodeName, info.Subresource, option, obj)
	if err != nil {
		return nil, err
	}
	id := app.Identifier()
	// A shared answer may be older than the request, so only watches share an application.
	if verb != metaserver.Watch {
		return app, nil
	}
	store, ok := a.Applications.LoadOrStore(id, app)
	if ok {
		app = store.(*metaserver.Application)
		app.Add()
		return app, nil
	}
	return app, nil
}

func (a *Agent) Apply(app *metaserver.Application) error {
	if app.Verb == metaserver.Watch {
		store, ok := a.Applications.Load(app.Identifier())
		if !ok {
			return fmt.Errorf("application %v has not been registered to agent", app.String())
		}
		app = store.(*metaserver.Application)
	}
	// Identical watches share app: one sends it, the others wait here and take its result.
	app.LockApply()
	defer app.UnlockApply()
	switch app.GetStatus() {
	case metaserver.PreApplying, metaserver.Completed:
		a.doApply(app)
	}
	switch app.GetStatus() {
	case metaserver.Approved:
		return nil
	case metaserver.Rejected:
		// cloudcore sets only the reason when its error is not an API status.
		if app.Error.ErrStatus.Status == "" {
			return errors.New(app.Reason)
		}
		return &app.Error
	default:
		return errors.New(app.Reason)
	}
}

func (a *Agent) doApply(app *metaserver.Application) {
	// a retried watch must not carry the result of its last attempt
	app.Reason, app.Error, app.RespBody = "", apierrors.StatusError{}, nil
	// encapsulate as a message
	app.Status = metaserver.InApplying
	msg := model.NewMessage("").SetRoute(metaserver.MetaServerSource, modules.DynamicControllerModuleGroup).FillBody(app)
	msg.SetResourceOperation("null", "null")
	resp, err := beehiveContext.SendSync(edgemodule.EdgeHubModuleName, *msg, 10*time.Second)
	if err != nil {
		app.Status = metaserver.Failed
		app.Reason = fmt.Sprintf("failed to access cloud Application center: %v", err)
		return
	}

	retApp, err := metaserver.MsgToApplication(resp)
	if err != nil {
		app.Status = metaserver.Failed
		app.Reason = fmt.Sprintf("failed to get Application from resp msg: %v", err)
		return
	}

	//merge returned application to local application
	app.Status = retApp.Status
	app.Reason = retApp.Reason
	app.Error = retApp.Error
	app.RespBody = retApp.RespBody
}

func (a *Agent) CloseApplication(appID string) {
	a.Applications.Delete(appID)
	a.SyncWatchAppOnConnected()
}

func (a *Agent) GC() {
	a.Applications.Range(func(key, value interface{}) bool {
		app := value.(*metaserver.Application)
		lastCloseTime := app.LastCloseTime()
		if !lastCloseTime.IsZero() && time.Since(lastCloseTime) >= time.Minute*5 {
			a.Applications.Delete(key)
		}
		return true
	})
}

// OnCloudConnected sends the watches opened through the cloud to it again, because a restarted
// cloudcore has lost its listeners (KEDEV-1280). Clients need not list again: cloudcore sends all
// objects of a watch it did not know, and its synccontroller the deletes that the node missed.
func (a *Agent) OnCloudConnected() {
	a.refusedSince.Store(nil)
	a.watchSyncQueue.Forget(watchSyncKey)
	a.watchSyncQueue.AddAfter(watchSyncKey, reconnectSyncDelay+time.Duration(rand.Int63n(int64(reconnectSyncSpread))))
}

func (a *Agent) SyncWatchAppOnConnected() {
	a.watchSyncQueue.Add(watchSyncKey)
}

func (a *Agent) watchSync() {
	for a.processNextWorkItem() {
	}
}

func (a *Agent) processNextWorkItem() bool {
	key, quit := a.watchSyncQueue.Get()
	if quit {
		return false
	}
	defer a.watchSyncQueue.Done(key)

	err := a.syncWatchApplications()
	if err != nil && !errors.Is(err, errWatchesRefused) {
		a.watchSyncQueue.AddRateLimited(key)
		return true
	}
	a.watchSyncQueue.Forget(key)
	if err == nil {
		a.refusedSince.Store(nil)
		return true
	}
	var refused time.Duration
	if since := a.refusedSince.Load(); since != nil {
		refused = time.Since(*since)
	} else {
		now := time.Now()
		a.refusedSince.Store(&now)
	}
	a.watchSyncQueue.AddAfter(key, min(max(refused, minRefusedDelay), maxRefusedDelay))
	return true
}

func (a *Agent) syncWatchApplications() error {
	if !connect.IsConnected() {
		// OnCloudConnected syncs them. Until then the messages would only pile up in edgehub.
		return nil
	}
	watchApps := a.listWatchApplications()

	msg := model.NewMessage("").SetRoute(metaserver.MetaServerSource, modules.DynamicControllerModuleGroup).FillBody(watchApps)
	msg.SetResourceOperation(metaserver.WatchAppSync, "null")

	resp, err := beehiveContext.SendSync(edgemodule.EdgeHubModuleName, *msg, 10*time.Second)
	if err != nil {
		klog.Errorf("syncWatchApplications SendSync msg err: %v", err)
		return err
	}

	failedWatchApps, err := metaserver.MsgToApplications(resp)
	if err != nil {
		klog.Errorf("syncWatchApplications MsgToApplications err: %v", err)
		return err
	}

	if len(failedWatchApps) > 0 {
		klog.Errorf("failed to process watch apps: %+v", failedWatchApps)
	}
	if a.anyOpen(failedWatchApps) {
		return errWatchesRefused
	}

	return nil
}

// anyOpen reports whether a client still uses one of apps. A watch that failed to open counts as
// closed: its client watches only the local store.
func (a *Agent) anyOpen(apps map[string]metaserver.Application) bool {
	for id := range apps {
		if app, ok := a.Applications.Load(id); ok && app.(*metaserver.Application).LastCloseTime().IsZero() {
			return true
		}
	}
	return false
}

func (a *Agent) listWatchApplications() map[string]metaserver.Application {
	watchApps := make(map[string]metaserver.Application)
	a.Applications.Range(func(key, value interface{}) bool {
		app := value.(*metaserver.Application)
		if app.Verb != metaserver.Watch {
			return true
		}

		// Only the request: cloudcore needs no more, and the result may be changing now.
		watchApps[app.ID] = metaserver.Application{
			ID:          app.ID,
			Key:         app.Key,
			Verb:        app.Verb,
			Nodename:    app.Nodename,
			Option:      app.Option,
			ReqBody:     app.ReqBody,
			Subresource: app.Subresource,
		}
		return true
	})

	return watchApps
}
