/*
Copyright 2022 The KubeEdge Authors.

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

package cloudconnection

import (
	"errors"
	"sync"
	"time"
)

// constants for cloud connection
const (
	CloudConnected    = "cloud_connected"
	CloudDisconnected = "cloud_disconnected"
)

var (
	// isCloudConnected indicate Whether the connection was
	// successfully established between edge and cloud
	isCloudConnected = false

	// connectedSince is when the present connection, or else the last one, was established
	connectedSince time.Time

	lock sync.RWMutex

	// ErrConnectionLost is sentinel err to indicate connection is lost between EdgeCore and CloudCore
	ErrConnectionLost = errors.New("connection lost between EdgeCore and CloudCore")
)

// SetConnected set isCloudConnected value
// true indicates edge and cloud establish connection successfully
// false indicates edge and cloud connection interrupted.
func SetConnected(isConnected bool) {
	lock.Lock()
	defer lock.Unlock()
	if isConnected && !isCloudConnected {
		connectedSince = time.Now()
	}
	isCloudConnected = isConnected
}

// ConnectedSince returns when the present connection, or else the last one, was established
func ConnectedSince() time.Time {
	lock.RLock()
	defer lock.RUnlock()
	return connectedSince
}

// IsConnected return isCloudConnected
func IsConnected() bool {
	lock.RLock()
	defer lock.RUnlock()
	return isCloudConnected
}
