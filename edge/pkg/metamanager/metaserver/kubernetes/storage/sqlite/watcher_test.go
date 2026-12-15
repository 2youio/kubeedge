package sqlite

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/apiserver/pkg/storage"

	v2 "github.com/kubeedge/kubeedge/edge/pkg/metamanager/dao/v2"
	"github.com/kubeedge/kubeedge/edge/pkg/metamanager/metaserver/kubernetes/storage/sqlite/imitator"
	fakeclient "github.com/kubeedge/kubeedge/edge/pkg/metamanager/metaserver/kubernetes/storage/sqlite/imitator/fake"
	"github.com/kubeedge/kubeedge/edge/pkg/metamanager/metaserver/kubernetes/storage/sqlite/imitator/watchhook"
)

const podsKey = "/core/v1/pods/default"

func testPod(rv string) *unstructured.Unstructured {
	pod := &unstructured.Unstructured{}
	pod.SetAPIVersion("v1")
	pod.SetKind("Pod")
	pod.SetNamespace("default")
	pod.SetName("web-0")
	pod.SetResourceVersion(rv)
	return pod
}

// hookWatch registers a real hook, as imitator.Watch does.
func hookWatch(t *testing.T) func(context.Context, string, uint64) <-chan watch.Event {
	return func(ctx context.Context, key string, rev uint64) <-chan watch.Event {
		ch := make(chan watch.Event)
		hook, err := watchhook.NewWatchHook(key, rev, watchhook.NewChanReceiver(ch))
		if err != nil {
			t.Error(err)
		}
		go func() {
			<-ctx.Done()
			hook.Stop()
			close(ch)
		}()
		return ch
	}
}

func nextEvent(t *testing.T, w watch.Interface) watch.Event {
	t.Helper()
	select {
	case e := <-w.ResultChan():
		return e
	case <-time.After(2 * time.Second):
		t.Fatal("no event")
		return watch.Event{}
	}
}

// A pod deleted after the rows were read, but before they were all sent, must still be DELETED.
func TestWatchDeleteDuringReplay(t *testing.T) {
	client := fakeclient.Client{
		GetRevisionF: func() uint64 { return 10 },
		ListF: func(context.Context, string) (imitator.Resp, error) {
			value, err := json.Marshal(testPod("10").Object)
			if err != nil {
				t.Error(err)
			}
			done := make(chan struct{})
			go func() {
				defer close(done)
				watchhook.Trigger(watch.Event{Type: watch.Deleted, Object: testPod("20")}, false)
			}()
			select {
			case <-done: // no watch took it
			case <-time.After(2 * time.Second):
				t.Error("Trigger waits for the watch to read the rows")
			}
			return imitator.Resp{Kvs: &[]v2.MetaV2{{Value: string(value)}}, Revision: 10}, nil
		},
		WatchF: hookWatch(t),
	}
	w, err := newWatcher(client, unstructured.UnstructuredJSONScheme).
		Watch(context.Background(), podsKey, 0, true, storage.Everything)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Stop()

	if e := nextEvent(t, w); e.Type != watch.Added {
		t.Fatalf("first event is %v, want ADDED", e.Type)
	}
	if e := nextEvent(t, w); e.Type != watch.Deleted {
		t.Fatalf("second event is %v, want DELETED", e.Type)
	}
}

// A watch that fails to read the rows must not block the events of the other watches.
func TestWatchReplayErrorReleasesEvents(t *testing.T) {
	triggered := make(chan struct{})
	client := fakeclient.Client{
		GetRevisionF: func() uint64 { return 10 },
		ListF: func(context.Context, string) (imitator.Resp, error) {
			go func() {
				defer close(triggered)
				watchhook.Trigger(watch.Event{Type: watch.Deleted, Object: testPod("20")}, false)
			}()
			time.Sleep(100 * time.Millisecond)
			return imitator.Resp{}, errors.New("database is locked")
		},
		WatchF: hookWatch(t),
	}
	w, err := newWatcher(client, unstructured.UnstructuredJSONScheme).
		Watch(context.Background(), podsKey, 0, true, storage.Everything)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Stop()

	if e := nextEvent(t, w); e.Type != watch.Error {
		t.Fatalf("event is %v, want ERROR", e.Type)
	}
	select {
	case <-triggered:
	case <-time.After(2 * time.Second):
		t.Fatal("Trigger is blocked by a watch that has ended")
	}
}

// A client that does not read the replayed objects must not block the events of the others.
func TestWatchSlowClientDoesNotBlockDuringReplay(t *testing.T) {
	value, err := json.Marshal(testPod("10").Object)
	if err != nil {
		t.Fatal(err)
	}
	rows := make([]v2.MetaV2, 2*(incomingBufSize+outgoingBufSize))
	for i := range rows {
		rows[i].Value = string(value)
	}
	client := fakeclient.Client{
		GetRevisionF: func() uint64 { return 10 },
		ListF: func(context.Context, string) (imitator.Resp, error) {
			return imitator.Resp{Kvs: &rows, Revision: 10}, nil
		},
		WatchF: hookWatch(t),
	}
	w, err := newWatcher(client, unstructured.UnstructuredJSONScheme).
		Watch(context.Background(), podsKey, 0, true, storage.Everything)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Stop()

	triggered := make(chan struct{})
	go func() {
		defer close(triggered)
		watchhook.Trigger(watch.Event{Type: watch.Deleted, Object: testPod("20")}, false)
	}()
	select {
	case <-triggered:
	case <-time.After(2 * time.Second):
		t.Fatal("Trigger is blocked by a slow client")
	}
	for range rows {
		if e := nextEvent(t, w); e.Type != watch.Added {
			t.Fatalf("event is %v, want ADDED", e.Type)
		}
	}
	if e := nextEvent(t, w); e.Type != watch.Deleted {
		t.Fatalf("event is %v, want DELETED", e.Type)
	}
}

func TestQueueUntilLimit(t *testing.T) {
	events := make(chan watch.Event, maxQueued+1)
	for range maxQueued + 1 {
		events <- watch.Event{Type: watch.Modified}
	}
	if _, err := queueUntil(make(chan error), events); err == nil {
		t.Error("the queue has no limit")
	}
}
