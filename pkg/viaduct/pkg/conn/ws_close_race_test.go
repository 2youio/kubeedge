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

package conn

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"

	"github.com/kubeedge/beehive/pkg/core/model"
	"github.com/kubeedge/kubeedge/pkg/viaduct/pkg/api"
	"github.com/kubeedge/kubeedge/pkg/viaduct/pkg/comm"
	"github.com/kubeedge/kubeedge/pkg/viaduct/pkg/lane"
)

// wsPair returns the cloud side (server) and the edge side (client) of a real
// websocket connection over loopback TCP.
func wsPair(t *testing.T) (server, client *websocket.Conn) {
	t.Helper()
	serverCh := make(chan *websocket.Conn, 1)
	up := websocket.Upgrader{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := up.Upgrade(w, r, nil)
		if err != nil {
			t.Errorf("upgrade: %v", err)
			return
		}
		serverCh <- c
	}))
	t.Cleanup(srv.Close)
	c, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(srv.URL, "http"), nil)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	return <-serverCh, c
}

// TestEdgeUnInitWhileCloudSends models the edge side of KEDEV-918: EdgeHub
// calls UnInit (WSConnection.Close) on a connection whose read loop
// (handleMessage) is still delivering messages from cloudcore into the fifo.
// The edge uses AutoRoute=false, so every message goes through
// MessageFifo.Put. Before the fix this panics with "send on closed channel"
// in MessageFifo.Put called from WSConnection.handleMessage.
func TestEdgeUnInitWhileCloudSends(t *testing.T) {
	for i := 0; i < 300; i++ {
		cloud, edge := wsPair(t)
		conn := NewWSConn(&ConnectionOptions{
			ConnType:  api.ProtocolTypeWS,
			ConnUse:   api.UseTypeMessage,
			Base:      edge,
			State:     &ConnectionState{State: api.StatConnected},
			AutoRoute: false, // as in edge/pkg/edgehub/clients/wsclient
		})
		conn.ServeConn()

		// EdgeHub's routeToEdge: reads until the fifo reports it is broken.
		var wg sync.WaitGroup
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				var m model.Message
				if err := conn.ReadMessage(&m); err != nil {
					return
				}
			}
		}()

		stop := make(chan struct{})
		go func() {
			l := lane.NewLane(api.ProtocolTypeWS, cloud)
			for {
				select {
				case <-stop:
					return
				default:
				}
				msg := model.NewMessage("").BuildRouter("cloud", "x", "res", "op").FillBody("payload")
				if err := l.WriteMessage(msg); err != nil {
					return
				}
			}
		}()
		time.Sleep(2 * time.Millisecond)
		_ = conn.Close() // EdgeHub.Start: <-reconnectChan; chClient.UnInit()
		wg.Wait()
		close(stop)
		_ = cloud.Close()
	}
}

// TestEdgeResumesWithBacklogThenUnInit models the incident sequence on
// edge-0003: while edgecore was stopped, cloudcore kept writing, so messages
// sit unread in the socket. edgecore resumes, its read loop starts draining
// the backlog, and EdgeHub tears the connection down at the same moment.
func TestEdgeResumesWithBacklogThenUnInit(t *testing.T) {
	for i := 0; i < 300; i++ {
		cloud, edge := wsPair(t)
		l := lane.NewLane(api.ProtocolTypeWS, cloud)
		// No more than the fifo holds: nobody reads it, and an overflow logs a warning.
		for j := 0; j < comm.MessageFiFoSizeMax; j++ {
			msg := model.NewMessage("").BuildRouter("cloud", "x", "res", "op").FillBody("payload")
			if err := l.WriteMessage(msg); err != nil {
				t.Fatalf("write: %v", err)
			}
		}
		conn := NewWSConn(&ConnectionOptions{
			ConnType:  api.ProtocolTypeWS,
			ConnUse:   api.UseTypeMessage,
			Base:      edge,
			State:     &ConnectionState{State: api.StatConnected},
			AutoRoute: false,
		})
		conn.ServeConn() // edgecore resumes: the read loop drains the backlog
		time.Sleep(100 * time.Microsecond)
		_ = conn.Close() // EdgeHub UnInit
		time.Sleep(time.Millisecond)
		_ = cloud.Close()
	}
}
