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

package application

import (
	"fmt"
	"sync"
	"testing"
)

// The results of both getters are iterated without the manager's lock, so adding and
// deleting listeners meanwhile must not touch them. Run with -race.
func TestIterateListenersWhileChanging(t *testing.T) {
	const (
		nodeName   = "node1"
		writers    = 4
		permanent  = 100
		iterations = 500
	)

	tests := []struct {
		name    string
		iterate func(lm *listenerManager) int
	}{
		{
			name: "GetListenersForNode",
			iterate: func(lm *listenerManager) int {
				n := 0
				for _, listener := range lm.GetListenersForNode(nodeName) {
					if listener.nodeName == nodeName {
						n++
					}
				}
				return n
			},
		},
		{
			name: "GetListenersForGVR",
			iterate: func(lm *listenerManager) int {
				n := 0
				for _, listener := range lm.GetListenersForGVR(testGVR) {
					if listener.gvr == testGVR {
						n++
					}
				}
				return n
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			lm := newListenerManager()
			for i := 0; i < permanent; i++ {
				lm.AddListener(NewSelectorListener(fmt.Sprintf("permanent-%d", i), nodeName, testGVR, selector1))
			}

			var wg sync.WaitGroup
			for w := 0; w < writers; w++ {
				wg.Add(1)
				go func(w int) {
					defer wg.Done()
					for i := 0; i < iterations; i++ {
						listener := NewSelectorListener(fmt.Sprintf("temporary-%d-%d", w, i), nodeName, testGVR, selector1)
						lm.AddListener(listener)
						lm.DeleteListener(listener)
					}
				}(w)
			}

			done := make(chan struct{})
			go func() {
				wg.Wait()
				close(done)
			}()

			for running := true; running; {
				select {
				case <-done:
					running = false
				default:
				}
				if n := tt.iterate(lm); n < permanent || n > permanent+writers {
					t.Errorf("got %d listeners, want %d to %d", n, permanent, permanent+writers)
					running = false
				}
			}
			<-done
		})
	}
}
