package storage

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand"
	"net/http"
	"net/url"
	"time"

	oteltrace "go.opentelemetry.io/otel/trace"
	"k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metainternalversion "k8s.io/apimachinery/pkg/apis/meta/internalversion"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/util/proxy"
	"k8s.io/apimachinery/pkg/watch"
	apirequest "k8s.io/apiserver/pkg/endpoints/request"
	genericregistry "k8s.io/apiserver/pkg/registry/generic/registry"
	"k8s.io/apiserver/pkg/registry/rest"
	"k8s.io/apiserver/pkg/storage"
	runtimeapi "k8s.io/cri-api/pkg/apis/runtime/v1"
	remote "k8s.io/cri-client/pkg"
	"k8s.io/klog/v2"

	"github.com/kubeedge/kubeedge/common/types"
	"github.com/kubeedge/kubeedge/edge/pkg/edged/config"
	"github.com/kubeedge/kubeedge/edge/pkg/metamanager/metaserver/agent"
	"github.com/kubeedge/kubeedge/edge/pkg/metamanager/metaserver/common"
	metaserverconfig "github.com/kubeedge/kubeedge/edge/pkg/metamanager/metaserver/config"
	"github.com/kubeedge/kubeedge/edge/pkg/metamanager/metaserver/kubernetes/storage/restful"
	"github.com/kubeedge/kubeedge/edge/pkg/metamanager/metaserver/kubernetes/storage/sqlite"
	"github.com/kubeedge/kubeedge/edge/pkg/metamanager/metaserver/kubernetes/storage/sqlite/imitator"
	patchutil "github.com/kubeedge/kubeedge/edge/pkg/metamanager/metaserver/kubernetes/storage/sqlite/util"
	"github.com/kubeedge/kubeedge/pkg/metaserver"
	"github.com/kubeedge/kubeedge/pkg/metaserver/util"
)

// REST implements a RESTStorage for all resource against imitator.
type REST struct {
	*genericregistry.Store
	*agent.Agent
	relists         *relists
	localWatchTimes localWatchTimes
}

type responder struct{}

func (r *responder) Error(w http.ResponseWriter, _ *http.Request, err error) {
	klog.ErrorS(err, "Error while proxying request")
	http.Error(w, err.Error(), http.StatusInternalServerError)
}

// NewREST returns a RESTStorage object that will work against all resources
func NewREST() (*REST, error) {
	store := &genericregistry.Store{
		NewFunc:                  func() runtime.Object { return &unstructured.Unstructured{} },
		NewListFunc:              func() runtime.Object { return &unstructured.UnstructuredList{} },
		DefaultQualifiedResource: schema.GroupResource{},

		KeyFunc:     metaserver.KeyFuncReq,
		KeyRootFunc: metaserver.KeyRootFunc,

		CreateStrategy: nil,
		UpdateStrategy: nil,
		DeleteStrategy: nil,

		TableConvertor:   nil,
		StorageVersioner: nil,
		Storage:          genericregistry.DryRunnableStorage{},
	}
	store.PredicateFunc = func(label labels.Selector, field fields.Selector) storage.SelectionPredicate {
		return storage.SelectionPredicate{
			Label:    label,
			Field:    field,
			GetAttrs: util.UnstructuredAttr,
		}
	}

	store.Storage.Storage = sqlite.New()
	store.Storage.Codec = unstructured.UnstructuredJSONScheme

	return &REST{store, agent.DefaultAgent, newRelists(), defaultLocalWatchTimes}, nil
}

// decorateList set list's gvk if it's gvk is empty
func decorateList(ctx context.Context, list runtime.Object) {
	info, ok := apirequest.RequestInfoFrom(ctx)
	if ok && list.GetObjectKind().GroupVersionKind().Empty() {
		gvk := schema.GroupVersionKind{
			Group:   info.APIGroup,
			Version: info.APIVersion,
			Kind:    util.UnsafeResourceToKind(info.Resource) + "List",
		}
		list.GetObjectKind().SetGroupVersionKind(gvk)
	}
}

func (r *REST) Get(ctx context.Context, _ string, options *metav1.GetOptions) (runtime.Object, error) {
	info, _ := apirequest.RequestInfoFrom(ctx)
	// Read before asking the cloud, so that its NotFound removes only this object's row,
	// not one a watch stored meanwhile for an object recreated under the same name.
	stored := storedValue(ctx)
	// First try to get the object from remote cloud
	obj, err := func() (runtime.Object, error) {
		app, err := r.Agent.Generate(ctx, metaserver.Get, *options, nil)
		if err != nil {
			klog.Errorf("[metaserver/reststorage] failed to generate application: %v", err)
			return nil, err
		}
		err = r.Agent.Apply(ctx, app)
		defer app.Close()
		if err != nil {
			klog.Errorf("[metaserver/reststorage] failed to get obj from cloud: %v", err)
			return nil, err
		}
		var obj = new(unstructured.Unstructured)
		err = json.Unmarshal(app.RespBody, obj)
		if err != nil {
			return nil, err
		}
		if info.Subresource != "" {
			klog.Infof("[metaserver/reststorage] successfully process get req (%v) through cloud", info.Path)
			return obj, nil
		}
		// save to local, ignore error
		if err := imitator.DefaultV2Client.InsertOrUpdateObj(context.TODO(), obj); err != nil {
			klog.V(3).Infof("failed to save obj to metav2, err: %v", err)
		}
		klog.Infof("[metaserver/reststorage] successfully process get req (%v) through cloud", info.Path)
		return obj, nil
	}()

	// The node stores the objects without their subresources. The pod's right was checked for the
	// subresource, so the stored object must neither be returned nor removed.
	if info.Subresource != "" {
		if err == nil {
			return obj, nil
		}
		if _, ok := err.(errors.APIStatus); ok {
			return nil, err
		}
		return nil, errors.NewServiceUnavailable(fmt.Sprintf("no answer from the cloud: %v", err))
	}

	// The cloud says the object is gone: the row must not serve it any longer (KEDEV-1007).
	// A GET with a resourceVersion may be answered from a lagging watch cache, so it keeps the row.
	if errors.IsNotFound(err) {
		if options.ResourceVersion == "" {
			deleteGone(decodeStored(stored))
		}
		return nil, err
	}

	// If we get object from cloud failed, try to get the object from the local metaManager.
	// Read again: a watch may have changed the row while the request waited for the cloud.
	if err != nil {
		obj, err = r.Store.Get(ctx, "", options) // name is needless, we get all key information from ctx
		if err != nil {
			return nil, errors.NewNotFound(schema.GroupResource{Group: info.APIGroup, Resource: info.Resource}, info.Name)
		}
		klog.Infof("[metaserver/reststorage] successfully process get req (%v) at local", info.Path)
	}
	return obj, err
}

// PassThrough
// The request is routed to the dynamic controller via the metaServer.
// If the request is approved, the response will be saved to local storage.
// It will be acquired from local data storage if it fails.
func (r *REST) PassThrough(ctx context.Context, options *metav1.GetOptions) ([]byte, error) {
	info, _ := apirequest.RequestInfoFrom(ctx)
	resp, err := func() ([]byte, error) {
		app, err := r.Agent.Generate(ctx, metaserver.ApplicationVerb(info.Verb), *options, nil)
		if err != nil {
			klog.Errorf("[metaserver/passThrough] failed to generate application: %v", err)
			return nil, err
		}
		err = r.Agent.Apply(ctx, app)
		defer app.Close()
		if err != nil {
			klog.Errorf("[metaserver/passThrough] failed to request from cloud: %v", err)
			return nil, err
		}

		err = imitator.DefaultV2Client.InsertOrUpdatePassThroughObj(context.TODO(), app.RespBody, app.Key)
		if err != nil {
			klog.Warningf("[metaserver/passThrough] failed to insert version information into database: %v", err)
		}
		return app.RespBody, nil
	}()
	if err != nil {
		resp, err = imitator.DefaultV2Client.GetPassThroughObj(ctx, info.Path)
		if err != nil {
			klog.Errorf("[metaserver/reststorage] failed to get req at local: %v", err)
			return nil, errors.NewNotFound(schema.GroupResource{Group: info.APIGroup, Resource: info.Resource}, info.Name)
		}
		klog.Infof("[metaserver/reststorage] successfully process get req (%v) at local", info.Path)
	}

	klog.Infof("[metaserver/passThrough] successfully process request (%v)", info.Path)
	return resp, nil
}

func (r *REST) List(ctx context.Context, options *metainternalversion.ListOptions) (runtime.Object, error) {
	info, _ := apirequest.RequestInfoFrom(ctx)
	request := listRequestOf(ctx, options, options.ResourceVersion)
	deletes := request.deletesSeen()
	nextPage := false
	if options.Continue != "" {
		// The client may hold an object deleted since the first page.
		request.resourceVersion = options.Continue
		var first uint64
		if first, nextPage = r.relists.takeServed(request); nextPage {
			deletes = first
		}
	}

	var list runtime.Object
	var err error
	var p *preparedList
	if options.Limit == 0 && options.Continue == "" {
		p = r.relists.takePrepared(request, false)
	}
	if p == nil {
		l, cloudErr := r.listFromCloud(ctx, options)
		if cloudErr == nil {
			list = l
		} else if options.Continue == "" && !refused(cloudErr) {
			p = r.relists.takePrepared(request, true)
		}
		if cloudErr != nil && p == nil && !r.Agent.Offline() {
			err := cloudError(cloudErr)
			if nextPage && repeated(err) {
				r.relists.addServed(request, deletes)
			}
			return nil, err
		}
	}
	if p != nil {
		list, deletes = p.list, p.deletes
	}
	if list == nil {
		// The node is offline: the local store is all there is.
		list, err = r.Store.List(ctx, options)
		if err != nil {
			return nil, err
		}
		klog.Infof("[metaserver/reststorage] successfully process list req (%v) at local", info.Path)
	}

	decorateList(ctx, list)
	if l, err := meta.ListAccessor(list); err == nil {
		// Only the last page of a list is followed by a watch.
		if request.resourceVersion = l.GetContinue(); request.resourceVersion == "" {
			request.resourceVersion = l.GetResourceVersion()
		}
		r.relists.addServed(request, deletes)
	}
	return list, nil
}

func (r *REST) listFromCloud(ctx context.Context, options *metainternalversion.ListOptions) (*unstructured.UnstructuredList, error) {
	info, _ := apirequest.RequestInfoFrom(ctx)
	app, err := r.Agent.Generate(ctx, metaserver.List, *options, nil)
	if err != nil {
		klog.Errorf("[metaserver/reststorage] failed to generate application: %v", err)
		return nil, err
	}
	err = r.Agent.Apply(ctx, app)
	defer app.Close()
	if err != nil {
		klog.Errorf("[metaserver/reststorage] failed to list obj from cloud: %v", err)
		return nil, err
	}
	var list = new(unstructured.UnstructuredList)
	err = json.Unmarshal(app.RespBody, list)
	if err != nil {
		return nil, err
	}
	// imitator.DefaultV2Client.InsertOrUpdateObj(context.TODO(), list)
	klog.Infof("[metaserver/reststorage] successfully process list req (%v) through cloud", info.Path)
	return list, nil
}

// cloudError is what a list or a watch returns when the cloud did not serve it and the node is not
// offline. The local store holds only the objects that reached this node, so it serves them only
// offline (KEDEV-1247). A timeout with Retry-After makes client-go retry the request; the delay
// varies, because cloudcore serves the requests of all nodes in turn and is slow already.
func cloudError(err error) error {
	if errors.HasStatusCause(err, metav1.CauseTypeResourceVersionTooLarge) {
		// client-go then lists without a resourceVersion.
		return withoutRetryAfter(err)
	}
	if seconds, ok := errors.SuggestsClientDelay(err); ok && seconds < 5 {
		// This is the apiserver's, mostly 1s. cloudcore has repeated the list for about 10s already,
		// and served no other node meanwhile. A reflector lists again with a growing delay.
		return withoutRetryAfter(err)
	}
	if _, ok := err.(errors.APIStatus); ok {
		return err
	}
	if _, ok := err.(agent.RejectedError); ok {
		return errors.NewInternalError(err)
	}
	return errors.NewTimeoutError(fmt.Sprintf("no answer from the cloud: %v", err), 5+rand.Intn(11))
}

// withoutRetryAfter returns a copy of err, which is an API status with details, that client-go does
// not answer by repeating the request.
func withoutRetryAfter(err error) error {
	status := err.(errors.APIStatus).Status()
	details := *status.Details
	details.RetryAfterSeconds = 0
	status.Details = &details
	return &errors.StatusError{ErrStatus: status}
}

// repeated reports whether client-go sends the same request again after err. After other errors it
// lists from the start.
func repeated(err error) bool {
	seconds, ok := errors.SuggestsClientDelay(err)
	return ok && seconds > 0
}

// refused reports whether err is the apiserver's no to the request, not a failure to serve it.
func refused(err error) bool {
	status, ok := err.(errors.APIStatus)
	return ok && status.Status().Code < http.StatusInternalServerError
}

func (r *REST) Watch(ctx context.Context, options *metainternalversion.ListOptions) (watch.Interface, error) {
	if options.ResourceVersion == "" || options.ResourceVersion == "0" {
		return r.watch(ctx, options)
	}
	request := listRequestOf(ctx, options, options.ResourceVersion)
	deletes, afterList := r.relists.takeServed(request)
	if !afterList && r.prepareRelist(ctx, options, options.ResourceVersion) == nil {
		klog.Infof("[metaserver/reststorage] watch of %s reopened from %s, the client must list again", request.key, options.ResourceVersion)
		return expiredWatch(options.ResourceVersion), nil
	}
	w, err := r.watch(ctx, options)
	// The watch gets events by now, so no delete falls between it and this check.
	if err == nil && afterList && request.deletesSeen() != deletes {
		// Nobody reads w during the list, and once its buffers are full it holds up all others.
		w.Stop()
		from := options.ResourceVersion
		if deletes == deletesMissed {
			from = "" // the list before may have been a local one, see runLocalWatch
		}
		if err = r.prepareRelist(ctx, options, from); err == nil {
			klog.Infof("[metaserver/reststorage] objects may be gone since the list of %s, the client must list again", request.key)
			return expiredWatch(options.ResourceVersion), nil
		}
		if err = cloudError(err); r.Agent.Offline() {
			w, err = r.watch(ctx, options)
		}
	}
	if err != nil {
		// A reflector repeats a watch after a 429 even without Retry-After.
		if afterList && (repeated(err) || errors.IsTooManyRequests(err)) {
			// Until the client's retry no watch is open, so a delete may not even reach this node.
			r.relists.addServed(request, deletesMissed)
		}
		return nil, err
	}
	return w, nil
}

func (r *REST) watch(ctx context.Context, options *metainternalversion.ListOptions) (watch.Interface, error) {
	info, _ := apirequest.RequestInfoFrom(ctx)

	// First try watch from remote cloud
	_, err := func() (runtime.Object, error) {
		app, err := r.Agent.Generate(ctx, metaserver.Watch, *options, nil)
		if err != nil {
			klog.Errorf("[metaserver/reststorage] failed to generate application: %v", err)
			return nil, err
		}
		err = r.Agent.Apply(ctx, app)
		// For watch long connection request, we close the application when the watch is closed.
		if err != nil {
			klog.Errorf("[metaserver/reststorage] failed to apply for a watch listener from cloud: %v", err)
			r.Agent.Abandon(app)
			return nil, err
		}

		ctx = util.WithApplicationID(ctx, app.ID)
		klog.Infof("[metaserver/reststorage] successfully apply for a watch listener (%v) through cloud", info.Path)
		return nil, nil
	}()

	if err != nil {
		klog.Errorf("[metaserver/reststorage] failed to get a approved application for watch(%v) from cloud application center, %v", info.Path, err)
		// A local watch gets only the events of the objects that reach this node.
		if !r.Agent.Offline() {
			return nil, cloudError(err)
		}
		klog.Infof("[metaserver/reststorage] the node is offline, watch(%v) at local", info.Path)
		return r.watchLocal(ctx, options)
	}

	return r.Store.Watch(ctx, options)
}

func (r *REST) Create(ctx context.Context, obj runtime.Object, _ rest.ValidateObjectFunc, options *metav1.CreateOptions) (runtime.Object, error) {
	obj, err := func() (runtime.Object, error) {
		app, err := r.Agent.Generate(ctx, metaserver.Create, *options, obj)
		if err != nil {
			klog.Errorf("[metaserver/reststorage] failed to generate application: %v", err)
			return nil, err
		}
		err = r.Agent.Apply(ctx, app)
		defer app.Close()
		if err != nil {
			klog.Errorf("[metaserver/reststorage] failed to create obj: %v", err)
			return nil, err
		}

		retObj := new(unstructured.Unstructured)
		if err := json.Unmarshal(app.RespBody, retObj); err != nil {
			return nil, err
		}
		return retObj, nil
	}()

	if err != nil {
		klog.Errorf("[metaserver/reststorage] failed to create (%v)", metaserver.KeyFunc(obj))
		return nil, err
	}

	klog.Infof("[metaserver/reststorage] successfully create (%v)", metaserver.KeyFunc(obj))
	return obj, nil
}

func (r *REST) Delete(ctx context.Context, _ string, _ rest.ValidateObjectFunc, options *metav1.DeleteOptions) (runtime.Object, bool, error) {
	key, _ := metaserver.KeyFuncReq(ctx, "")
	app, err := r.Agent.Generate(ctx, metaserver.Delete, options, nil)
	if err != nil {
		klog.Errorf("[metaserver/reststorage] failed to generate application: %v", err)
		return nil, false, err
	}
	// No watch may cover the object, so nothing else would remove its row (KEDEV-1133).
	stored := storedValue(ctx)
	err = r.Agent.Apply(ctx, app)
	defer app.Close()
	if err != nil {
		if errors.IsNotFound(err) {
			deleteGone(decodeStored(stored))
		}
		klog.Errorf("[metaserver/reststorage] failed to delete (%v) through cloud", key)
		return nil, false, err
	}
	if obj := decodeStored(stored); obj != nil && goneOnDelete(obj, options) {
		deleteGone(obj)
	}
	klog.Infof("[metaserver/reststorage] successfully delete (%v) through cloud", key)
	return nil, true, nil
}

// storedValue returns the meta_v2 row under the request's key undecoded, or "" if there is none or
// the request is for a subresource, which has no row: the key is that of the object itself.
// Decoding, which merges a pod's podpatch, waits until the row is to be removed.
func storedValue(ctx context.Context) string {
	if info, ok := apirequest.RequestInfoFrom(ctx); ok && info.Subresource != "" {
		return ""
	}
	key, err := metaserver.KeyFuncReq(ctx, "")
	if err != nil {
		return ""
	}
	resp, err := imitator.DefaultV2Client.Get(ctx, key)
	if err != nil || resp.Kvs == nil || len(*resp.Kvs) != 1 {
		return ""
	}
	return (*resp.Kvs)[0].Value
}

// decodeStored decodes a row storedValue returned, or returns nil.
func decodeStored(value string) *unstructured.Unstructured {
	if value == "" {
		return nil
	}
	obj := new(unstructured.Unstructured)
	if err := patchutil.DecodeStored(unstructured.UnstructuredJSONScheme, value, obj); err != nil {
		klog.Errorf("[metaserver/reststorage] failed to decode stored obj: %v", err)
		return nil
	}
	return obj
}

// deleteGone removes the row of obj, read before the request, once the cloud has answered
// that the object is gone. This node's pods are left to the pod delete that edged handles.
func deleteGone(obj *unstructured.Unstructured) {
	if obj == nil {
		return
	}
	if gvk := obj.GroupVersionKind(); gvk.Group == "" && gvk.Kind == "Pod" {
		if node, _, _ := unstructured.NestedString(obj.Object, "spec", "nodeName"); node == metaserverconfig.Config.NodeName {
			return
		}
	}
	imitator.DefaultV2Client.DeleteGone(obj)
}

// goneOnDelete reports whether a delete the cloud accepted removed stored at once; otherwise the
// object waits for finalizers, dependents or the kubelet. A row older than a finalizer goes early:
// watches see DELETED while the object terminates, and a later GET stores it again.
func goneOnDelete(stored runtime.Object, options *metav1.DeleteOptions) bool {
	if options != nil {
		if len(options.DryRun) > 0 || (options.OrphanDependents != nil && *options.OrphanDependents) {
			return false
		}
		if p := options.PropagationPolicy; p != nil && *p != metav1.DeletePropagationBackground {
			return false
		}
	}
	accessor, err := meta.Accessor(stored)
	if err != nil || len(accessor.GetFinalizers()) > 0 {
		return false
	}
	gvk := stored.GetObjectKind().GroupVersionKind()
	if orphansByDefault(gvk) && (options == nil || (options.PropagationPolicy == nil && options.OrphanDependents == nil)) {
		return false
	}
	// A Namespace waits for its contents to go, and a pod's delete is graceful.
	return gvk.Group != "" || (gvk.Kind != "Namespace" && gvk.Kind != "Pod")
}

// orphansByDefault reports whether the apiserver orphans gvk's dependents when a delete names no
// policy: it then adds the orphan finalizer, and the object stays until the GC removes it.
func orphansByDefault(gvk schema.GroupVersionKind) bool {
	return gvk == schema.GroupVersionKind{Group: "batch", Version: "v1", Kind: "Job"} ||
		gvk == schema.GroupVersionKind{Version: "v1", Kind: "ReplicationController"}
}

func (r *REST) Update(ctx context.Context, _ string, objInfo rest.UpdatedObjectInfo, _ rest.ValidateObjectFunc, _ rest.ValidateObjectUpdateFunc, _ bool, options *metav1.UpdateOptions) (runtime.Object, bool, error) {
	obj, err := objInfo.UpdatedObject(ctx, nil)
	if err != nil {
		return nil, false, errors.NewInternalError(err)
	}

	reqInfo, _ := apirequest.RequestInfoFrom(ctx)
	var app *metaserver.Application
	if reqInfo.Subresource == "status" {
		app, err = r.Agent.Generate(ctx, metaserver.UpdateStatus, options, obj)
	} else {
		app, err = r.Agent.Generate(ctx, metaserver.Update, options, obj)
	}
	if err != nil {
		klog.Errorf("[metaserver/reststorage] failed to generate application: %v", err)
		return nil, false, err
	}
	defer app.Close()
	if err := r.Agent.Apply(ctx, app); err != nil {
		return nil, false, err
	}
	retObj := new(unstructured.Unstructured)
	if err := json.Unmarshal(app.RespBody, retObj); err != nil {
		return nil, false, errors.NewInternalError(err)
	}
	return retObj, false, nil
}

func (r *REST) Patch(ctx context.Context, pi metaserver.PatchInfo) (runtime.Object, error) {
	app, err := r.Agent.Generate(ctx, metaserver.Patch, pi, nil)
	if err != nil {
		klog.Errorf("[metaserver/reststorage] failed to generate application: %v", err)
		return nil, err
	}
	defer app.Close()
	if err := r.Agent.Apply(ctx, app); err != nil {
		return nil, err
	}
	retObj := new(unstructured.Unstructured)
	if err := json.Unmarshal(app.RespBody, retObj); err != nil {
		return nil, errors.NewInternalError(err)
	}
	return retObj, nil
}

func (r *REST) Restart(ctx context.Context, restartInfo common.RestartInfo) *types.RestartResponse {
	namespace := restartInfo.Namespace
	podNames := restartInfo.PodNames
	restartResponse := &types.RestartResponse{
		ErrMessages: make([]string, 0),
		LogMessages: make([]string, 0),
	}

	endpoint := config.Config.Edged.TailoredKubeletConfig.ContainerRuntimeEndpoint
	logger := klog.Background()
	remoteRuntimeService, err := remote.NewRemoteRuntimeService(endpoint, time.Second*10, oteltrace.NewNoopTracerProvider(), &logger)
	if err != nil {
		errMessage := fmt.Sprintf("new remote runtimeservice with err: %v", err)
		klog.Errorf("[metaserver/restart] %v", errMessage)
		restartResponse.ErrMessages = append(restartResponse.ErrMessages, errMessage)
		return restartResponse
	}
	for _, podName := range podNames {
		labelSelector := map[string]string{
			"io.kubernetes.pod.name":      podName,
			"io.kubernetes.pod.namespace": namespace,
		}

		filter := &runtimeapi.ContainerFilter{
			LabelSelector: labelSelector,
		}
		containers, err := remoteRuntimeService.ListContainers(ctx, filter)
		if err != nil {
			errMessage := fmt.Sprintf("failed to list containers: %v", err)
			klog.Warningf("[metaserver/restart] %v", errMessage)
			restartResponse.ErrMessages = append(restartResponse.ErrMessages, errMessage)
			continue
		}

		if len(containers) == 0 {
			errMessage := fmt.Sprintf("not found pod:\"/%s/%s\"", namespace, podName)
			klog.Warningf("[metaserver/restart] %v", errMessage)
			restartResponse.ErrMessages = append(restartResponse.ErrMessages, errMessage)
			continue
		}

		count := 0
		var errMessage string
		for _, container := range containers {
			containerID := container.Id
			err := remoteRuntimeService.StopContainer(ctx, containerID, 3)
			if err != nil {
				errMessage += fmt.Sprintf("failed to stop container %s for pod \"/%s/%s\" with err:%v\n", container.Metadata.Name, namespace, podName, err)
			} else {
				count++
			}
		}

		if count == len(containers) {
			message := fmt.Sprintf("the pod \"%s/%s\" restart successful", namespace, podName)
			klog.V(4).Infof("[metaserver/restart] %v", message)
			restartResponse.LogMessages = append(restartResponse.LogMessages, message)
		} else {
			klog.Warningf("[metaserver/restart] %v", errMessage)
			restartResponse.ErrMessages = append(restartResponse.ErrMessages, errMessage)
		}
	}
	return restartResponse
}

// Get logs from container through edged API.
func (r *REST) Logs(ctx context.Context, logsInfo common.LogsInfo) (*types.LogsResponse, *http.Response) {
	nameSpace := logsInfo.Namespace
	podName := logsInfo.PodName

	logsResponse := &types.LogsResponse{
		ErrMessages: make([]string, 0),
		LogMessages: make([]string, 0),
	}

	if !config.Config.Edged.Enable {
		errMessage := "edged is not enabled"
		klog.Errorf("[metaserver/logs] %v", errMessage)
		logsResponse.ErrMessages = append(logsResponse.ErrMessages, errMessage)
		return logsResponse, nil
	}

	endpoint := config.Config.Edged.TailoredKubeletConfig.ContainerRuntimeEndpoint
	logger := klog.Background()
	remoteRuntimeService, err := remote.NewRemoteRuntimeService(endpoint, time.Second*10, oteltrace.NewNoopTracerProvider(), &logger)
	if err != nil {
		errMessage := fmt.Sprintf("new remote runtimeservice with err: %v", err)
		klog.Errorf("[metaserver/logs] %v", errMessage)
		logsResponse.ErrMessages = append(logsResponse.ErrMessages, errMessage)
		return logsResponse, nil
	}

	labelSelector := map[string]string{
		"io.kubernetes.pod.name":      podName,
		"io.kubernetes.pod.namespace": nameSpace,
	}

	filter := &runtimeapi.ContainerFilter{
		LabelSelector: labelSelector,
	}

	containers, err := remoteRuntimeService.ListContainers(ctx, filter)
	if err != nil {
		errMessage := fmt.Sprintf("failed to list containers: %v", err)
		klog.Warningf("[metaserver/logs] %v", errMessage)
		logsResponse.ErrMessages = append(logsResponse.ErrMessages, errMessage)
		return logsResponse, nil
	}

	if len(containers) == 0 {
		errMessage := fmt.Sprintf("not found pod:\"/%s/%s\"", nameSpace, podName)
		klog.Warningf("[metaserver/logs] %v", errMessage)
		logsResponse.ErrMessages = append(logsResponse.ErrMessages, errMessage)
		return logsResponse, nil
	}

	var container string

	if logsInfo.ContainerName != "" {
		for _, c := range containers {
			if c.Metadata.Name == logsInfo.ContainerName {
				container = c.Metadata.Name
				break
			}
		}
	} else {
		container = containers[0].Metadata.Name
	}

	req := restful.LogsRequest(nameSpace, podName, container, logsInfo)
	res, err := req.RestfulRequest()
	if err != nil {
		errMessage := fmt.Sprintf("failed to get logs for container %s for pod \"/%s/%s\" with err:%v", container, nameSpace, podName, err)
		klog.Warningf("[metaserver/logs] %v", errMessage)
		logsResponse.ErrMessages = append(logsResponse.ErrMessages, errMessage)
	}

	return logsResponse, res
}

// Exec command in container through edged API.
// Return http.Handler for exec when stdin is a tty.
func (r *REST) Exec(ctx context.Context, execInfo common.ExecInfo) (*types.ExecResponse, http.Handler) {
	nameSpace := execInfo.Namespace
	podName := execInfo.PodName
	container := execInfo.Container
	commands := execInfo.Commands
	stdin := execInfo.Stdin
	stdout := execInfo.Stdout
	stderr := execInfo.Stderr
	tty := execInfo.TTY

	execResponse := &types.ExecResponse{
		ErrMessages:    make([]string, 0),
		RunOutMessages: make([]string, 0),
		RunErrMessages: make([]string, 0),
	}

	if !config.Config.Edged.Enable {
		errMessage := "edged is not enabled"
		klog.Errorf("[metaserver/exec] %v", errMessage)
		execResponse.ErrMessages = append(execResponse.ErrMessages, errMessage)
		return execResponse, nil
	}

	if commands == nil {
		errMessage := "You must specify at least one command for the container"
		klog.Errorf("[metaserver/exec] %v", errMessage)
		execResponse.ErrMessages = append(execResponse.ErrMessages, errMessage)
		return execResponse, nil
	}

	endpoint := config.Config.Edged.TailoredKubeletConfig.ContainerRuntimeEndpoint
	logger := klog.Background()
	remoteRuntimeService, err := remote.NewRemoteRuntimeService(endpoint, time.Second*10, oteltrace.NewNoopTracerProvider(), &logger)
	if err != nil {
		errMessage := fmt.Sprintf("new remote runtimeservice with err: %v", err)
		klog.Errorf("[metaserver/exec] %v", errMessage)
		execResponse.ErrMessages = append(execResponse.ErrMessages, errMessage)
		return execResponse, nil
	}

	labelSelector := map[string]string{
		"io.kubernetes.pod.name":      podName,
		"io.kubernetes.pod.namespace": nameSpace,
	}

	filter := &runtimeapi.ContainerFilter{
		LabelSelector: labelSelector,
	}

	containers, err := remoteRuntimeService.ListContainers(ctx, filter)
	if err != nil {
		errMessage := fmt.Sprintf("failed to list containers: %v", err)
		klog.Warningf("[metaserver/exec] %v", errMessage)
		execResponse.ErrMessages = append(execResponse.ErrMessages, errMessage)
		return execResponse, nil
	}

	if len(containers) == 0 {
		errMessage := fmt.Sprintf("not found pod:\"/%s/%s\"", nameSpace, podName)
		klog.Warningf("[metaserver/exec] %v", errMessage)
		execResponse.ErrMessages = append(execResponse.ErrMessages, errMessage)
		return execResponse, nil
	}

	var execContainer *runtimeapi.Container
	var execContainerID string

	if container == "" {
		if len(containers) > 1 {
			errMessage := fmt.Sprintf("more than one container in pod:\"/%s/%s\"", nameSpace, podName)
			klog.Warningf("[metaserver/exec] %v", errMessage)
			execResponse.ErrMessages = append(execResponse.ErrMessages, errMessage)
			return execResponse, nil
		}
		execContainer = containers[0]
		execContainerID = execContainer.Id
	} else {
		for _, c := range containers {
			if c.Metadata.Name == container {
				execContainer = c
				execContainerID = execContainer.Id
				break
			}
		}
		if execContainer == nil {
			errMessage := fmt.Sprintf("not found container %s in pod:\"/%s/%s\"", container, nameSpace, podName)
			klog.Warningf("[metaserver/exec] %v", errMessage)
			execResponse.ErrMessages = append(execResponse.ErrMessages, errMessage)
			return execResponse, nil
		}
	}

	if !tty {
		stdout, stderr, err := remoteRuntimeService.ExecSync(ctx, execContainerID, commands, time.Second*10)
		if err != nil {
			errMessage := fmt.Sprintf("failed to exec command %s for container %s for pod \"/%s/%s\" with err:%v", commands, execContainer.Metadata.Name, nameSpace, podName, err)
			klog.Warningf("[metaserver/exec] %v", errMessage)
			execResponse.ErrMessages = append(execResponse.ErrMessages, errMessage)
			return execResponse, nil
		}

		outString := string(stdout)
		errString := string(stderr)

		if outString != "" {
			execResponse.RunOutMessages = append(execResponse.RunOutMessages, outString)
			execResponse.RunErrMessages = append(execResponse.RunErrMessages, errString)
			return execResponse, nil
		}
	} else {
		res, err := remoteRuntimeService.Exec(ctx, &runtimeapi.ExecRequest{
			ContainerId: execContainerID,
			Cmd:         commands,
			Stdin:       stdin,
			Stdout:      stdout,
			Stderr:      stderr,
			Tty:         true,
		})
		if err != nil {
			errMessage := fmt.Sprintf("failed to exec command %s for container %s for pod \"/%s/%s\" with err:%v", commands, execContainer.Metadata.Name, nameSpace, podName, err)
			klog.Warningf("[metaserver/exec] %v", errMessage)
			execResponse.ErrMessages = append(execResponse.ErrMessages, errMessage)
			return execResponse, nil
		}

		execURL, err := url.Parse(res.Url)
		if err != nil {
			errMessage := fmt.Sprintf("failed to parse exec url with err:%v", err)
			klog.Warningf("[metaserver/exec] %v", errMessage)
			execResponse.ErrMessages = append(execResponse.ErrMessages, errMessage)
			return execResponse, nil
		}

		handler := proxy.NewUpgradeAwareHandler(execURL, nil, false, true, &responder{})
		return execResponse, handler
	}
	return execResponse, nil
}
