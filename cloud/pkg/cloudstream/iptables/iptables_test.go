//go:build linux
// +build linux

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

package iptables

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/tools/cache"

	cloudcoreConfig "github.com/kubeedge/api/apis/componentconfig/cloudcore/v1alpha1"
	"github.com/kubeedge/kubeedge/cloud/pkg/common/modules"
	"github.com/kubeedge/kubeedge/common/constants"
)

const (
	liveIP    = "10.0.0.1"
	deletedIP = "10.0.0.2"
)

func newTunnelPort() *v1.ConfigMap {
	return &v1.ConfigMap{ObjectMeta: metav1.ObjectMeta{
		Namespace: constants.SystemNamespace,
		Name:      modules.TunnelPort,
		Annotations: map[string]string{
			modules.TunnelPortRecordAnnotationKey: `{"ipTunnelPort":{"` + liveIP + `":10351,"` + deletedIP + `":10352},"port":{"10351":true,"10352":true}}`,
		},
	}}
}

func newPod(namespace, name, ip string, labels map[string]string) *v1.Pod {
	return &v1.Pod{
		TypeMeta:   metav1.TypeMeta{APIVersion: "v1", Kind: "Pod"},
		ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: name, Labels: labels, ResourceVersion: "2"},
		Status:     v1.PodStatus{PodIP: ip},
	}
}

// apiServer answers the lists and watches of ConfigMaps and pods, for one namespace or for all of them.
type apiServer struct {
	configMaps []*v1.ConfigMap
	pods       []*v1.Pod
	deletedPod chan *v1.Pod
	updated    chan *v1.ConfigMap
}

func (s *apiServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	path := strings.TrimPrefix(r.URL.Path, "/api/v1/")
	namespace := ""
	if rest, ok := strings.CutPrefix(path, "namespaces/"); ok {
		namespace, path, _ = strings.Cut(rest, "/")
	}
	w.Header().Set("Content-Type", "application/json")
	switch {
	case path == "configmaps/"+modules.TunnelPort && r.Method == http.MethodPut:
		body, _ := io.ReadAll(r.Body)
		cm := &v1.ConfigMap{}
		if err := runtime.DecodeInto(scheme.Codecs.UniversalDeserializer(), body, cm); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		_ = json.NewEncoder(w).Encode(cm)
		s.updated <- cm
	case path == "configmaps/"+modules.TunnelPort:
		_ = json.NewEncoder(w).Encode(newTunnelPort())
	case r.URL.Query().Get("watch") != "":
		s.watch(w, r, path)
	case path == "configmaps":
		list := &v1.ConfigMapList{ListMeta: metav1.ListMeta{ResourceVersion: "1"}}
		for _, cm := range s.configMaps {
			if namespace == "" || cm.Namespace == namespace {
				list.Items = append(list.Items, *cm)
			}
		}
		_ = json.NewEncoder(w).Encode(list)
	case path == "pods":
		list := &v1.PodList{ListMeta: metav1.ListMeta{ResourceVersion: "1"}}
		for _, pod := range s.pods {
			if namespace == "" || pod.Namespace == namespace {
				list.Items = append(list.Items, *pod)
			}
		}
		_ = json.NewEncoder(w).Encode(list)
	default:
		http.NotFound(w, r)
	}
}

func (s *apiServer) watch(w http.ResponseWriter, r *http.Request, resource string) {
	w.WriteHeader(http.StatusOK)
	w.(http.Flusher).Flush()
	if resource == "pods" {
		select {
		case pod := <-s.deletedPod:
			_ = json.NewEncoder(w).Encode(map[string]interface{}{"type": "DELETED", "object": pod})
			w.(http.Flusher).Flush()
		case <-r.Context().Done():
			return
		}
	}
	<-r.Context().Done()
}

// startManager starts the informers of a Manager against s, without its iptables loop.
func startManager(t *testing.T, s *apiServer) *Manager {
	t.Helper()
	server := httptest.NewServer(s)
	ctx, cancel := context.WithCancel(context.Background())
	kubeClient = nil
	t.Cleanup(func() {
		cancel()
		server.CloseClientConnections()
		server.Close()
		kubeClient = nil
	})

	im := NewIptablesManager(&cloudcoreConfig.KubeAPIConfig{Master: server.URL, QPS: 100, Burst: 100}, 10003)
	im.sharedInformerFactory.Start(ctx.Done())
	go im.listenCloudCore(ctx)
	go im.worker(ctx)
	t.Cleanup(im.queuePod.ShutDown)

	syncCtx, syncCancel := context.WithTimeout(ctx, 10*time.Second)
	defer syncCancel()
	require.True(t, cache.WaitForCacheSync(syncCtx.Done(), im.cmListerSynced,
		im.sharedInformerFactory.Core().V1().Pods().Informer().HasSynced))
	return im
}

func TestCachesOnlySystemNamespace(t *testing.T) {
	cloudcore := map[string]string{constants.SystemName: constants.CloudConfigMapName}
	im := startManager(t, &apiServer{
		configMaps: []*v1.ConfigMap{
			newTunnelPort(),
			{ObjectMeta: metav1.ObjectMeta{Namespace: "tenant", Name: "big"}, Data: map[string]string{"k": "v"}},
		},
		pods: []*v1.Pod{
			newPod(constants.SystemNamespace, "cloudcore", liveIP, cloudcore),
			newPod("tenant", "app", "10.1.0.1", nil),
		},
	})

	configMaps := im.sharedInformerFactory.Core().V1().ConfigMaps().Informer().GetStore().ListKeys()
	assert.Equal(t, []string{constants.SystemNamespace + "/" + modules.TunnelPort}, configMaps)
	pods := im.sharedInformerFactory.Core().V1().Pods().Informer().GetStore().ListKeys()
	assert.Equal(t, []string{constants.SystemNamespace + "/cloudcore"}, pods)

	record, err := im.getLatestTunnelPortRecords()
	require.NoError(t, err)
	assert.Equal(t, map[string]int{liveIP: 10351, deletedIP: 10352}, record.IPTunnelPort)
}

func TestDeletedCloudCoreLeavesTunnelPort(t *testing.T) {
	cloudcore := map[string]string{constants.SystemName: constants.CloudConfigMapName}
	old := newPod(constants.SystemNamespace, "cloudcore-old", deletedIP, cloudcore)
	s := &apiServer{
		configMaps: []*v1.ConfigMap{newTunnelPort()},
		pods:       []*v1.Pod{newPod(constants.SystemNamespace, "cloudcore-new", liveIP, cloudcore), old},
		deletedPod: make(chan *v1.Pod, 1),
		updated:    make(chan *v1.ConfigMap, 1),
	}
	startManager(t, s)

	s.deletedPod <- old

	select {
	case cm := <-s.updated:
		record := &TunnelPortRecord{}
		require.NoError(t, json.Unmarshal([]byte(cm.Annotations[modules.TunnelPortRecordAnnotationKey]), record))
		assert.Equal(t, map[string]int{liveIP: 10351}, record.IPTunnelPort)
	case <-time.After(10 * time.Second):
		t.Fatal("the tunnelport ConfigMap was not updated")
	}
}
