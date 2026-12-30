package metamanager

import (
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	authenticationv1 "k8s.io/api/authentication/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/klog/v2"

	beehiveContext "github.com/kubeedge/beehive/pkg/core/context"
	"github.com/kubeedge/beehive/pkg/core/model"
	cloudmodules "github.com/kubeedge/kubeedge/cloud/pkg/common/modules"
	"github.com/kubeedge/kubeedge/common/constants"
	connect "github.com/kubeedge/kubeedge/edge/pkg/common/cloudconnection"
	msgutil "github.com/kubeedge/kubeedge/edge/pkg/common/message"
	"github.com/kubeedge/kubeedge/edge/pkg/common/modules"
	"github.com/kubeedge/kubeedge/edge/pkg/metamanager/client"
	metaManagerConfig "github.com/kubeedge/kubeedge/edge/pkg/metamanager/config"
	"github.com/kubeedge/kubeedge/edge/pkg/metamanager/dao"
	v2 "github.com/kubeedge/kubeedge/edge/pkg/metamanager/dao/v2"
	"github.com/kubeedge/kubeedge/edge/pkg/metamanager/metaserver/kubernetes/storage/sqlite/imitator"
	"github.com/kubeedge/kubeedge/pkg/metaserver"
)

// Constants to check metamanager processes
const (
	OK                   = "OK"
	GroupResource        = "resource"
	CloudControllerModel = "edgecontroller"
	errNotConnected      = "not connected"
)

func feedbackError(err error, request model.Message) {
	errResponse := model.NewErrorMessage(&request, err.Error()).SetRoute(modules.MetaManagerModuleName, request.GetGroup())
	if request.GetSource() == modules.EdgedModuleName {
		sendToEdged(errResponse, request.IsSync())
	} else {
		sendToCloud(errResponse)
	}
}

func feedbackResponse(message *model.Message, parentID string, resp *model.Message) {
	resp.BuildHeader(resp.GetID(), parentID, resp.GetTimestamp())
	sendToEdged(resp, message.IsSync())
	respToCloud := message.NewRespByMessage(resp, OK)
	sendToCloud(respToCloud)
}

func sendToEdged(message *model.Message, sync bool) {
	if sync {
		beehiveContext.SendResp(*message)
	} else {
		beehiveContext.Send(modules.EdgedModuleName, *message)
	}
}

func sendToCloud(message *model.Message) {
	beehiveContext.SendToGroup(string(metaManagerConfig.Config.ContextSendGroup), *message)
}

func sendToTwin(message *model.Message) {
	beehiveContext.Send(modules.DeviceTwinModuleName, *message)
}

func sentToMetamanager(message *model.Message, sync bool) {
	if sync {
		beehiveContext.SendResp(*message)
	} else {
		beehiveContext.Send(modules.MetaManagerModuleName, *message)
	}
}

// Resource format: <namespace>/<restype>[/resid]
// return <reskey, restype, resid>
func parseResource(message *model.Message) (string, string, string) {
	resource := message.GetResource()
	tokens := strings.Split(resource, constants.ResourceSep)
	resType := ""
	resID := ""
	switch len(tokens) {
	case 2:
		resType = tokens[len(tokens)-1]
	case 3:
		resType = tokens[len(tokens)-2]
		resID = tokens[len(tokens)-1]
	default:
	}
	if resType != model.ResourceTypeServiceAccountToken {
		return resource, resType, resID
	}
	var tokenReq authenticationv1.TokenRequest
	content, err := message.GetContentData()
	if err != nil {
		klog.Errorf("failed to get token request from message %s, error %s", message.GetID(), err)
		return "", "", ""
	}
	if err = json.Unmarshal(content, &tokenReq); err != nil {
		klog.Errorf("failed to unmarshal token request from message %s, error %s", message.GetID(), err)
		return "", "", ""
	}

	trTokens := strings.Split(resource, constants.ResourceSep)
	if len(trTokens) != 3 {
		klog.Errorf("failed to get resource %s name and namespace", resource)
		return "", "", ""
	}
	return client.KeyFunc(trTokens[2], trTokens[0], &tokenReq), resType, ""
}

// is resource type require remote query
func requireRemoteQuery(resType string) bool {
	return resType == model.ResourceTypeConfigmap ||
		resType == model.ResourceTypeSecret ||
		resType == constants.ResourceTypePersistentVolume ||
		resType == constants.ResourceTypePersistentVolumeClaim ||
		resType == constants.ResourceTypeVolumeAttachment ||
		resType == model.ResourceTypeNode ||
		resType == model.ResourceTypeServiceAccountToken ||
		resType == model.ResourceTypeLease ||
		resType == model.ResourceTypeCSR ||
		resType == model.ResourceTypeK8sCA
}

func msgDebugInfo(message *model.Message) string {
	return fmt.Sprintf("msgID[%s] resource[%s]", message.GetID(), message.GetResource())
}

func (m *metaManager) handleMessage(message *model.Message) error {
	resKey, resType, _ := parseResource(message)
	switch message.GetOperation() {
	case model.InsertOperation, model.UpdateOperation, model.PatchOperation, model.ResponseOperation:
		content, err := message.GetContentData()
		if err != nil {
			klog.Errorf("get message content data failed, message: %s, error: %s", msgDebugInfo(message), err)
			return fmt.Errorf("get message content data failed, error: %s", err)
		}
		meta := &dao.Meta{
			Key:   resKey,
			Type:  resType,
			Value: string(content)}
		err = dao.InsertOrUpdate(meta)
		if err != nil {
			klog.Errorf("insert or update meta failed, message: %s, error: %v", msgDebugInfo(message), err)
			return fmt.Errorf("insert or update meta failed, %s", err)
		}
	case model.DeleteOperation:
		if resType == model.ResourceTypePod {
			err := processDeletePodDB(*message)
			if err != nil {
				klog.Errorf("delete pod meta failed, message %s, err: %v", msgDebugInfo(message), err)
				return fmt.Errorf("failed to delete pod meta to DB: %s", err)
			}
		} else {
			err := deleteMeta(resKey, message)
			if err != nil {
				klog.Errorf("delete meta failed, %s", msgDebugInfo(message))
				return fmt.Errorf("delete meta failed, %s", err)
			}
		}
	}
	return nil
}

// deleteMeta deletes the meta row of a non-pod resource. When the message names a UID, a row
// holding another one stays, as in meta_v2.
func deleteMeta(key string, message *model.Message) error {
	var obj metav1.PartialObjectMetadata
	if content, err := message.GetContentData(); err == nil && json.Unmarshal(content, &obj) == nil && obj.UID != "" {
		num, err := dao.DeleteMetaByKeyAndUID(key, string(obj.UID))
		if err == nil && num == 0 {
			klog.V(2).Infof("don't need to delete meta %s: no row with uid %s", key, obj.UID)
		}
		return err
	}
	return dao.DeleteMetaByKey(key)
}

func processDeletePodDB(message model.Message) error {
	var msgPod corev1.Pod
	msgContent, err := message.GetContentData()
	if err != nil {
		return err
	}

	err = json.Unmarshal(msgContent, &msgPod)
	if err != nil {
		return err
	}

	num, err := dao.DeleteMetaByKeyAndPodUID(message.GetResource(), string(msgPod.UID))
	if err != nil {
		return err
	}
	if num == 0 {
		klog.V(2).Infof("don't need to delete pod DB")
		return nil
	}

	podPatchKey := strings.Replace(message.GetResource(),
		constants.ResourceSep+model.ResourceTypePod+constants.ResourceSep,
		constants.ResourceSep+model.ResourceTypePodPatch+constants.ResourceSep, 1)
	err = dao.DeleteMetaByKey(podPatchKey)
	if err != nil {
		return err
	}

	return nil
}

func (m *metaManager) processInsert(message model.Message) {
	if _, resType, _ := parseResource(&message); resType == model.ResourceTypeEvent {
		sendToCloud(&message)
		return
	}
	imitator.DefaultV2Client.Inject(message)

	msgSource := message.GetSource()
	if msgSource == modules.EdgedModuleName {
		if !connect.IsConnected() {
			klog.Warningf("process remote failed, req[%s], err: %v", msgDebugInfo(&message), errNotConnected)
			feedbackError(fmt.Errorf("failed to process remote: %s", errNotConnected), message)
			return
		}
		m.processRemote(message)
		return
	}
	if err := m.handleMessage(&message); err != nil {
		feedbackError(err, message)
		return
	}
	if msgSource == cloudmodules.DeviceControllerModuleName {
		message.SetRoute(modules.MetaGroup, modules.DeviceTwinModuleName)
		beehiveContext.Send(modules.DeviceTwinModuleName, message)
	} else if msgSource != cloudmodules.PolicyControllerModuleName {
		// Notify edged
		sendToEdged(&message, false)
	}

	resp := message.NewRespByMessage(&message, OK)
	sendToCloud(resp)
}

func (m *metaManager) processUpdate(message model.Message) {
	_, resType, _ := parseResource(&message)
	if resType == model.ResourceTypeEvent {
		sendToCloud(&message)
		return
	}
	imitator.DefaultV2Client.Inject(message)

	msgSource := message.GetSource()
	if msgSource == modules.EdgedModuleName && resType == model.ResourceTypeLease {
		if !connect.IsConnected() {
			klog.Warningf("process remote failed, req[%s], err: %v", msgDebugInfo(&message), errNotConnected)
			feedbackError(fmt.Errorf("failed to process remote: %s", errNotConnected), message)
			return
		}
		m.processRemote(message)
		return
	}
	if err := m.handleMessage(&message); err != nil {
		feedbackError(err, message)
		return
	}
	switch msgSource {
	case modules.EdgedModuleName:
		// For pod status update message, we need to wait for the response message
		// to ensure that the pod status is correctly reported to the kube-apiserver
		sendToCloud(&message)
		resp := message.NewRespByMessage(&message, OK)
		sendToEdged(resp, message.IsSync())
	case cloudmodules.EdgeControllerModuleName, cloudmodules.DynamicControllerModuleName:
		sendToEdged(&message, message.IsSync())
		resp := message.NewRespByMessage(&message, OK)
		sendToCloud(resp)
	case cloudmodules.DeviceControllerModuleName:
		resp := message.NewRespByMessage(&message, OK)
		sendToCloud(resp)
		message.SetRoute(modules.MetaGroup, modules.DeviceTwinModuleName)
		beehiveContext.Send(modules.DeviceTwinModuleName, message)
	case cloudmodules.PolicyControllerModuleName:
		resp := message.NewRespByMessage(&message, OK)
		sendToCloud(resp)
	case modules.MetaManagerModuleName:
		// Process the update message from MetaManager(MetaServer)
		// which is used to update the device in edge node.
		sendToTwin(&message)
		resp := message.NewRespByMessage(&message, OK)
		sentToMetamanager(resp, message.IsSync())
	default:
		klog.Errorf("unsupport message source, %s", msgSource)
	}
}

func (m *metaManager) processPatch(message model.Message) {
	_, resType, _ := parseResource(&message)
	if resType == model.ResourceTypeEvent {
		sendToCloud(&message)
		return
	}
	// A pod patch without a status only asks for the pod. Stored, it would replace the last status.
	if resType != model.ResourceTypePodPatch || hasStatus(&message) {
		if err := m.handleMessage(&message); err != nil {
			feedbackError(err, message)
			return
		}
	}

	if connect.IsConnected() {
		sendToCloud(&message)
	} else {
		feedbackError(connect.ErrConnectionLost, message)
	}
}

// hasStatus reports whether the patch has a status, or cannot be read.
func hasStatus(message *model.Message) bool {
	var patch map[string]json.RawMessage
	content, err := message.GetContentData()
	if err != nil || json.Unmarshal(content, &patch) != nil {
		return true
	}
	_, ok := patch["status"]
	return ok
}

func (m *metaManager) processResponse(message model.Message) {
	if err := m.handleMessage(&message); err != nil {
		feedbackError(err, message)
		return
	}
	// Notify edged if the data is coming from cloud
	if message.GetSource() == CloudControllerModel {
		sendToEdged(&message, message.IsSync())
	} else {
		// Send to cloud if the update request is coming from edged
		sendToCloud(&message)
	}
}

func (m *metaManager) processDelete(message model.Message) {
	imitator.DefaultV2Client.Inject(message)
	_, resType, _ := parseResource(&message)
	if resType == model.ResourceTypePod && message.GetSource() == modules.EdgedModuleName {
		// if pod is deleted in K8s, then a new delete message will be sent to edge
		sendToCloud(&message)
		return
	}

	if err := m.handleMessage(&message); err != nil {
		feedbackError(err, message)
		return
	}
	msgSource := message.GetSource()
	if msgSource == cloudmodules.DeviceControllerModuleName {
		message.SetRoute(modules.MetaGroup, modules.DeviceTwinModuleName)
		beehiveContext.Send(modules.DeviceTwinModuleName, message)
	}

	if msgSource != cloudmodules.PolicyControllerModuleName {
		// Notify edged
		sendToEdged(&message, false)
	}
	resp := message.NewRespByMessage(&message, OK)
	sendToCloud(resp)
}

func (m *metaManager) processQuery(message model.Message) {
	resKey, resType, resID := parseResource(&message)
	var metas *[]string
	var err error
	if requireRemoteQuery(resType) && connect.IsConnected() {
		m.processRemote(message)
		return
	}

	if resID == "" {
		// Get specific type resources. Service account token queries land here,
		// and client.getTokenRemotely takes this reply as "cloud unreachable".
		metas, err = dao.QueryMeta("type", resType)
	} else {
		metas, err = dao.QueryMeta("key", resKey)
	}
	if err != nil {
		klog.Errorf("query meta failed, %s", msgDebugInfo(&message))
		feedbackError(fmt.Errorf("failed to query meta in DB: %s", err), message)
	} else {
		resp := message.NewRespByMessage(&message, *metas)
		resp.SetRoute(modules.MetaManagerModuleName, resp.GetGroup())
		sendToEdged(resp, message.IsSync())
	}
}

func (m *metaManager) processRemote(message model.Message) {
	go func() {
		// TODO: retry
		resp, err := askCloud(message)
		if err == nil {
			err = m.storeRemote(&message, resp)
		}
		if err != nil {
			feedbackError(err, message)
			return
		}
		feedbackResponse(&message, message.GetID(), &resp)
	}()
}

func askCloud(message model.Message) (model.Message, error) {
	request := message
	// The caller waits for a reply to the original ID.
	request.UpdateID()
	resp, err := beehiveContext.SendSync(
		string(metaManagerConfig.Config.ContextSendModule),
		request,
		time.Duration(metaManagerConfig.Config.RemoteQueryTimeout)*time.Second)
	if err != nil {
		klog.Errorf("process remote failed, req[%s], err: %v", msgDebugInfo(&message), err)
		return resp, fmt.Errorf("failed to process remote: %s", err)
	}
	klog.V(4).Infof("process remote: req[%s], resp[%s]", msgDebugInfo(&message), msgDebugInfo(&resp))
	return resp, nil
}

// storeRemote stores the object of a reply, if it holds one.
func (m *metaManager) storeRemote(request *model.Message, resp model.Message) error {
	respDB, ok := remoteRespToCache(resp)
	if !ok {
		return nil
	}
	row := tokenRowForRequest(request, &respDB)
	if row == nil {
		return nil
	}
	if err := m.handleMessage(row); err != nil {
		return err
	}
	return storeReply(row)
}

// storeReply stores the object of a reply for MetaServer too. cloudhub records it as delivered to
// this node, so no watch on the node would ever get this version from the cloud (KEDEV-1281). It
// must come before the acknowledgement: until then cloudhub sends no newer version.
func storeReply(resp *model.Message) error {
	switch _, resType, _ := parseResource(resp); resType {
	case model.ResourceTypeConfigmap, model.ResourceTypeSecret, constants.ResourceTypePersistentVolume,
		constants.ResourceTypePersistentVolumeClaim:
	default:
		// cloudhub keeps no record of the others. It records a VolumeAttachment under a namespace
		// that edged made up, so its DELETE would not find the row.
		return nil
	}
	content, err := resp.GetContentData()
	if err != nil {
		return err
	}
	obj := objectOf(content)
	if obj == nil {
		return nil // the cloud's NotFound
	}
	if err := imitator.DefaultV2Client.StoreNewer(obj); err != nil {
		return fmt.Errorf("failed to store %s for MetaServer: %v", resp.GetResource(), err)
	}
	return nil
}

func objectOf(content []byte) *unstructured.Unstructured {
	obj := new(unstructured.Unstructured)
	if err := json.Unmarshal(content, &obj.Object); err != nil || obj.GetUID() == "" {
		return nil
	}
	return obj
}

// askForEarlierReplies asks the cloud again for the ConfigMaps and Secrets of replies stored before
// storeReply existed. edged reads them from meta and does not ask. They are not copied from there:
// the object may be gone, and nothing would remove the copy. Volumes edged asks for at each start.
func (m *metaManager) askForEarlierReplies(done <-chan struct{}, retry time.Duration) {
	// Not forever: the object may be gone, or cloudhub may refuse the request without an answer.
	rounds := 3
	wait.PollImmediateUntil(retry, func() (bool, error) { //nolint:errcheck
		if !connect.IsConnected() {
			return false, nil
		}
		keys, err := repliesMissingInMetaServer()
		if err != nil {
			klog.Errorf("failed to look for objects that MetaServer lacks: %v", err)
			return false, nil
		}
		// One at a time, because all nodes may do this after an upgrade.
		failed := false
		for _, key := range keys {
			if !connect.IsConnected() {
				return false, nil
			}
			if err := m.askAgain(key); err != nil {
				klog.Warningf("MetaServer still lacks %s: %v", key, err)
				failed = true
			}
		}
		rounds--
		return !failed || rounds == 0, nil
	}, done)
}

func (m *metaManager) askAgain(key string) error {
	request := msgutil.BuildMsg(modules.MetaGroup, "", modules.EdgedModuleName, key, model.QueryOperation, nil)
	resp, err := askCloud(*request)
	if err != nil {
		return err
	}
	// Also if the write fails: cloudhub sends the node nothing else until it has this, and the next
	// round asks again.
	defer sendToCloud(resp.NewRespByMessage(&resp, OK))
	content, err := resp.GetContentData()
	if err != nil {
		return err
	}
	if objectOf(content) == nil {
		// Keep the row that edged uses: a cloudcore that has just started may not know the object yet.
		return errors.New("the cloud sent no object")
	}
	return m.storeRemote(request, resp)
}

// repliesMissingInMetaServer returns the keys of the ConfigMaps and Secrets that are in meta, but
// not in meta_v2, or there only in an older version.
func repliesMissingInMetaServer() ([]string, error) {
	var keys []string
	for _, resType := range []string{model.ResourceTypeConfigmap, model.ResourceTypeSecret} {
		rows, err := dao.QueryAllMeta("type", resType)
		if err != nil {
			return nil, err
		}
		for _, row := range *rows {
			obj := objectOf([]byte(row.Value))
			if obj == nil {
				continue
			}
			key, err := metaserver.KeyFuncObj(obj)
			if err != nil {
				klog.Errorf("no MetaServer key for %s: %v", row.Key, err)
				continue
			}
			stored, err := v2.RawMetaByGVRNN(metaserver.ParseKey(key))
			if err != nil {
				return nil, err
			}
			rv, err := strconv.ParseUint(obj.GetResourceVersion(), 10, 64)
			if err != nil || len(*stored) == 0 || (*stored)[0].ResourceVersion < rv {
				keys = append(keys, row.Key)
			}
		}
	}
	return keys, nil
}

// tokenRowForRequest stores a service account token under the spec kubelet asked for,
// with the token and expiry of the reply, because the API server fills in default audiences.
// It returns nil for a token reply with no token or expiry, such as a cloud refusal.
func tokenRowForRequest(req, resp *model.Message) *model.Message {
	if _, resType, _ := parseResource(req); resType != model.ResourceTypeServiceAccountToken {
		return resp
	}
	var got authenticationv1.TokenRequest
	respData, err := resp.GetContentData()
	if err == nil {
		err = json.Unmarshal(respData, &got)
	}
	if err != nil {
		klog.Warningf("do not store the reply to token %s: %v", req.GetResource(), err)
		return nil
	}
	if got.Status.Token == "" || got.Status.ExpirationTimestamp.IsZero() {
		klog.V(4).Infof("do not store the reply to token %s: it has no token or no expiry", req.GetResource())
		return nil
	}
	var asked authenticationv1.TokenRequest
	reqData, err := req.GetContentData()
	if err == nil {
		err = json.Unmarshal(reqData, &asked)
	}
	if err != nil {
		klog.Warningf("store token %s under the reply's spec: %v", req.GetResource(), err)
		return resp
	}
	got.Spec = asked.Spec
	row := *resp
	row.Content = &got
	return &row
}

// The reply content is a decoded map over WebSocket and raw bytes over QUIC, so it is checked as JSON.
func remoteRespToCache(resp model.Message) (model.Message, bool) {
	content, err := resp.GetContentData()
	if err != nil {
		// handleMessage reports it to the caller.
		return resp, true
	}
	var fields map[string]json.RawMessage
	if json.Unmarshal(content, &fields) != nil {
		return resp, false
	}
	if isObjectResp(fields) {
		if string(fields["Err"]) != "null" {
			klog.V(4).Infof("process remote objResp err: %s", fields["Err"])
			return resp, false
		}
		resp.Content = []byte(fields["Object"])
		return resp, true
	}
	resp.Content = content
	var status metav1.Status
	if json.Unmarshal(fields["ErrStatus"], &status) == nil && status.Status == metav1.StatusFailure {
		klog.V(4).Infof("process remote err: %s", status.Message)
		return resp, apierrors.IsNotFound(&apierrors.StatusError{ErrStatus: status})
	}
	// The cloud sets the kind of every object it returns, so anything else is an error.
	var kind string
	return resp, json.Unmarshal(fields["kind"], &kind) == nil && kind != ""
}

func isObjectResp(data map[string]json.RawMessage) bool {
	_, ok := data["Object"]
	if !ok {
		return false
	}
	_, ok = data["Err"]
	return ok
}

func (m *metaManager) processVolume(message model.Message) {
	klog.Info("process volume started")
	back, err := beehiveContext.SendSync(modules.EdgedModuleName, message, constants.CSISyncMsgRespTimeout)
	klog.Infof("process volume get: req[%+v], back[%+v], err[%+v]", message, back, err)
	if err != nil {
		klog.Errorf("process volume send to edged failed: %v", err)
	}

	resp := message.NewRespByMessage(&message, back.GetContent())
	sendToCloud(resp)
	klog.Infof("process volume send to cloud resp[%+v]", resp)
}

func (m *metaManager) process(message model.Message) {
	operation := message.GetOperation()

	switch operation {
	case model.InsertOperation:
		m.processInsert(message)
	case model.UpdateOperation:
		m.processUpdate(message)
	case model.PatchOperation:
		m.processPatch(message)
	case model.DeleteOperation:
		m.processDelete(message)
	case model.QueryOperation:
		m.processQuery(message)
	case model.ResponseOperation:
		m.processResponse(message)
	case constants.CSIOperationTypeCreateVolume,
		constants.CSIOperationTypeDeleteVolume,
		constants.CSIOperationTypeControllerPublishVolume,
		constants.CSIOperationTypeControllerUnpublishVolume:
		m.processVolume(message)
	default:
		klog.Errorf("metamanager not supported operation: %v", operation)
	}
}

func (m *metaManager) runMetaManager() {
	for {
		select {
		case <-beehiveContext.Done():
			klog.Warning("MetaManager main loop stop")
			return
		default:
		}
		msg, err := beehiveContext.Receive(m.Name())
		if err != nil {
			klog.Errorf("get a message %+v: %v", msg, err)
			continue
		}
		klog.V(2).Infof("get a message %+v", msg)
		m.process(msg)
	}
}
