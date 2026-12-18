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
	"sync"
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

var DefaultAgent = NewApplicationAgent()

// Agent used for generating application and do apply
type Agent struct {
	// Applications stores the watch applications. Other requests are never shared.
	Applications sync.Map
	// appsLock keeps Abandon from removing a watch application that Generate is sharing.
	appsLock sync.Mutex
	// watchSyncQueue store the watch request sync message
	watchSyncQueue workqueue.RateLimitingInterface
	// answers tells a cloud that is slow from one that does not answer at all
	answers answers
}

// NewApplicationAgent create edge agent for list/watch
func NewApplicationAgent() *Agent {
	defaultAgent := &Agent{
		watchSyncQueue: workqueue.NewRateLimitingQueue(workqueue.DefaultControllerRateLimiter()),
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
	a.appsLock.Lock()
	defer a.appsLock.Unlock()
	store, ok := a.Applications.LoadOrStore(id, app)
	if ok {
		app = store.(*metaserver.Application)
		app.Add()
		return app, nil
	}
	return app, nil
}

// RejectedError is the answer of a cloud that failed to serve the request, with no API status.
type RejectedError string

func (e RejectedError) Error() string { return string(e) }

// Apply sends app to the cloud and waits for the answer, or until ctx, the client's request, ends.
func (a *Agent) Apply(ctx context.Context, app *metaserver.Application) error {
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
	if ctx.Err() != nil && awaitsClient(app) {
		return ctx.Err()
	}
	switch app.GetStatus() {
	case metaserver.PreApplying, metaserver.Completed:
		a.doApply(ctx, app)
	}
	switch app.GetStatus() {
	case metaserver.Approved:
		return nil
	case metaserver.Rejected:
		// cloudcore sets only the reason when its error is not an API status.
		if app.Error.ErrStatus.Status == "" {
			return RejectedError(app.Reason)
		}
		return &app.Error
	default:
		return errors.New(app.Reason)
	}
}

func (a *Agent) doApply(ctx context.Context, app *metaserver.Application) {
	// a retried watch must not carry the result of its last attempt
	app.Reason, app.Error, app.RespBody = "", apierrors.StatusError{}, nil
	// encapsulate as a message
	app.Status = metaserver.InApplying
	// A copy, because edgehub encodes the message later, when the application may be changing.
	request := requestOf(app)
	msg := model.NewMessage("").SetRoute(metaserver.MetaServerSource, modules.DynamicControllerModuleGroup).FillBody(&request)
	msg.SetResourceOperation("null", "null")
	long := awaitsClient(app)
	if !long {
		// The answer changes the local store, whether or not the client still waits.
		ctx = context.WithoutCancel(ctx)
	}
	resp, err := a.answers.request(ctx, *msg, long, func() {
		if app.Verb == metaserver.Watch {
			// The cloud would go on sending the events of a watch that nobody uses. The sync tells
			// it which are in use, once the clients that gave up have abandoned this one.
			a.watchSyncQueue.AddAfter("SyncWatchApp", lateSyncDelay)
		}
	})
	if err != nil && ctx.Err() != nil {
		// Only this client gave up. The next one that waits for the same watch sends it again.
		app.Status = metaserver.PreApplying
		app.Reason = fmt.Sprintf("the client gave up: %v", err)
		return
	}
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

// awaitsClient reports whether app matters only as long as its client waits: a list or a watch.
func awaitsClient(app *metaserver.Application) bool {
	return app.Verb == metaserver.List || app.Verb == metaserver.Watch
}

// Abandon closes a watch application that was not approved, and forgets it if no other client
// shares it.
func (a *Agent) Abandon(app *metaserver.Application) {
	a.appsLock.Lock()
	defer a.appsLock.Unlock()
	app.Close()
	if !app.LastCloseTime().IsZero() {
		a.Applications.CompareAndDelete(app.ID, app)
	}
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

func (a *Agent) SyncWatchAppOnConnected() {
	a.watchSyncQueue.Add("SyncWatchApp")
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
	if err == nil {
		a.watchSyncQueue.Forget(key)
		return true
	}

	a.watchSyncQueue.AddRateLimited(key)
	return true
}

func (a *Agent) syncWatchApplications() error {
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

	klog.Errorf("failed to process watch apps: %+v", failedWatchApps)

	return nil
}

func (a *Agent) listWatchApplications() map[string]metaserver.Application {
	watchApps := make(map[string]metaserver.Application)
	a.Applications.Range(func(key, value interface{}) bool {
		app := value.(*metaserver.Application)
		if app.Verb != metaserver.Watch {
			return true
		}

		watchApps[app.ID] = requestOf(app)
		return true
	})

	return watchApps
}

// requestOf returns the request in app without the result, which may be changing and which
// cloudcore does not need.
func requestOf(app *metaserver.Application) metaserver.Application {
	return metaserver.Application{
		ID:          app.ID,
		Key:         app.Key,
		Verb:        app.Verb,
		Nodename:    app.Nodename,
		Option:      app.Option,
		ReqBody:     app.ReqBody,
		Subresource: app.Subresource,
	}
}
