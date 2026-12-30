package sqlite

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/apiserver/pkg/storage"

	v2 "github.com/kubeedge/kubeedge/edge/pkg/metamanager/dao/v2"
	"github.com/kubeedge/kubeedge/edge/pkg/metamanager/metaserver/kubernetes/storage/sqlite/imitator"
	fakeclient "github.com/kubeedge/kubeedge/edge/pkg/metamanager/metaserver/kubernetes/storage/sqlite/imitator/fake"
	"github.com/kubeedge/kubeedge/edge/pkg/metamanager/metaserver/kubernetes/storage/sqlite/imitator/watchhook"
	"github.com/kubeedge/kubeedge/pkg/metaserver/util"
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
	rows := make([]v2.MetaV2, 2*(incomingBufSize+outgoingBufSize))
	for i := range rows {
		pod := testPod("10")
		pod.SetName(fmt.Sprintf("web-%d", i))
		value, err := json.Marshal(pod.Object)
		if err != nil {
			t.Fatal(err)
		}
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

// A DELETE without resourceVersion must reach no watch, also while meta_v2 is empty.
func TestWatchEmptyStoreChecksRevision(t *testing.T) {
	var got uint64
	client := fakeclient.Client{
		GetRevisionF: func() uint64 { return 0 },
		ListF: func(context.Context, string) (imitator.Resp, error) {
			return imitator.Resp{Kvs: &[]v2.MetaV2{}}, nil
		},
		WatchF: func(ctx context.Context, key string, rev uint64) <-chan watch.Event {
			got = rev
			return hookWatch(t)(ctx, key, rev)
		},
	}
	w, err := newWatcher(client, unstructured.UnstructuredJSONScheme).
		Watch(context.Background(), podsKey, 0, true, storage.Everything)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Stop()
	if got == 0 {
		t.Error("registered at 0, which turns the check off")
	}
	watchhook.Trigger(watch.Event{Type: watch.Deleted, Object: testPod("")}, true)
	select {
	case e := <-w.ResultChan():
		t.Errorf("got %v", e)
	case <-time.After(200 * time.Millisecond):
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

// testWatch watches the pods with app=web while the events in during come between the registration of the watch
// and the read of rows. The revision before is 10.
func testWatch(t *testing.T, rows []*unstructured.Unstructured, during ...watch.Event) watch.Interface {
	t.Helper()
	var stored []v2.MetaV2
	for _, row := range rows {
		value, err := json.Marshal(row.Object)
		if err != nil {
			t.Fatal(err)
		}
		stored = append(stored, v2.MetaV2{Value: string(value)})
	}
	client := fakeclient.Client{
		GetRevisionF: func() uint64 { return 10 },
		ListF: func(context.Context, string) (imitator.Resp, error) {
			for _, e := range during {
				watchhook.Trigger(e, true)
			}
			return imitator.Resp{Kvs: &stored, Revision: 10}, nil
		},
		WatchF: hookWatch(t),
	}
	w, err := newWatcher(client, unstructured.UnstructuredJSONScheme).
		Watch(context.Background(), podsKey, 0, true, storage.SelectionPredicate{
			Label:    labels.SelectorFromSet(labels.Set{"app": "web"}),
			Field:    fields.Everything(),
			GetAttrs: util.UnstructuredAttr,
		})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(w.Stop)
	return w
}

func podWithUID(rv, uid string) *unstructured.Unstructured {
	pod := testPod(rv)
	pod.SetUID(types.UID(uid))
	pod.SetLabels(map[string]string{"app": "web"})
	return pod
}

func TestWatchEventsDuringReplay(t *testing.T) {
	pod := func(rv string) *unstructured.Unstructured { return podWithUID(rv, "old") }
	recreated := podWithUID("14", "new")
	unselected := podWithUID("14", "new")
	unselected.SetLabels(map[string]string{"app": "other"})
	event := func(eventType watch.EventType, obj *unstructured.Unstructured) watch.Event {
		return watch.Event{Type: eventType, Object: obj}
	}
	tests := []struct {
		name   string
		rows   []*unstructured.Unstructured
		during []watch.Event
		want   []string
	}{
		{"the first revision after the registration", []*unstructured.Unstructured{pod("10")},
			[]watch.Event{event(watch.Modified, pod("11"))}, []string{"ADDED 10", "MODIFIED 11"}},
		{"older than the row", []*unstructured.Unstructured{pod("13")},
			[]watch.Event{event(watch.Modified, pod("12"))}, []string{"ADDED 13"}},
		{"the row's own", []*unstructured.Unstructured{pod("13")},
			[]watch.Event{event(watch.Modified, pod("13"))}, []string{"ADDED 13"}},
		{"changed, then deleted before the read", nil,
			[]watch.Event{event(watch.Modified, pod("12")), event(watch.Deleted, pod("13"))}, []string{"DELETED 13"}},
		{"deleted after the read", []*unstructured.Unstructured{pod("12")},
			[]watch.Event{event(watch.Deleted, pod("12"))}, []string{"ADDED 12", "DELETED 12"}},
		{"deleted and recreated before the read", []*unstructured.Unstructured{recreated},
			[]watch.Event{event(watch.Deleted, pod("13"))}, []string{"ADDED 14"}},
		{"recreated and deleted again after the read", []*unstructured.Unstructured{pod("12")},
			[]watch.Event{event(watch.Deleted, pod("13")), event(watch.Added, recreated), event(watch.Deleted, recreated)},
			[]string{"ADDED 12", "DELETED 13", "DELETED 14"}},
		{"an existing object, then an older version of it", nil,
			[]watch.Event{event(watch.Added, pod("7")), event(watch.Modified, pod("5"))}, []string{"ADDED 7"}},
		{"recreated after the read", []*unstructured.Unstructured{pod("12")},
			[]watch.Event{event(watch.Deleted, pod("13")), event(watch.Added, recreated)},
			[]string{"ADDED 12", "DELETED 13", "ADDED 14"}},
		{"older than the row, which is no longer selected", []*unstructured.Unstructured{unselected},
			[]watch.Event{event(watch.Modified, podWithUID("13", "new"))}, nil},
		{"recreated before the read, no longer selected", []*unstructured.Unstructured{unselected},
			[]watch.Event{event(watch.Deleted, pod("13")), event(watch.Added, unselected)}, []string{"DELETED 13"}},
		{"deleted after the read, without a UID", []*unstructured.Unstructured{pod("12")},
			[]watch.Event{event(watch.Deleted, podWithUID("12", ""))}, []string{"ADDED 12", "DELETED 12"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			w := testWatch(t, test.rows, test.during...)
			got := receive(w, -1)
			if !reflect.DeepEqual(got, test.want) {
				t.Errorf("got %v, want %v", got, test.want)
			}
		})
	}
}

// Events that come after the rows were read, one by one. The store's revision is 10, from
// another object, so a lower one only says that the pod is older than that object.
func TestWatchEventsAfterReplay(t *testing.T) {
	pod := func(rv string) *unstructured.Unstructured { return podWithUID(rv, "old") }
	unselectedNew := podWithUID("14", "new")
	unselectedNew.SetLabels(map[string]string{"app": "other"})
	unselected := podWithUID("8", "old")
	unselected.SetLabels(map[string]string{"app": "other"})
	event := func(eventType watch.EventType, obj *unstructured.Unstructured) watch.Event {
		return watch.Event{Type: eventType, Object: obj}
	}
	tests := []struct {
		name   string
		rows   []*unstructured.Unstructured
		events []watch.Event
		want   []string
	}{
		{"an existing object arrives late", nil,
			[]watch.Event{event(watch.Added, pod("5"))}, []string{"ADDED 5"}},
		{"a change below the store's revision", []*unstructured.Unstructured{pod("5")},
			[]watch.Event{event(watch.Modified, pod("7"))}, []string{"ADDED 5", "MODIFIED 7"}},
		{"older than the row", []*unstructured.Unstructured{pod("7")},
			[]watch.Event{event(watch.Modified, pod("5"))}, []string{"ADDED 7"}},
		{"older than the last event", nil,
			[]watch.Event{event(watch.Added, pod("7")), event(watch.Modified, pod("5"))}, []string{"ADDED 7"}},
		{"older than the last event, which was not selected", nil,
			[]watch.Event{event(watch.Modified, unselected), event(watch.Modified, pod("7"))}, nil},
		{"changed on the node, with the same resourceVersion", []*unstructured.Unstructured{pod("7")},
			[]watch.Event{event(watch.Modified, pod("7"))}, []string{"ADDED 7", "MODIFIED 7"}},
		{"the version it has, once more", []*unstructured.Unstructured{pod("7")},
			[]watch.Event{event(watch.Added, pod("7"))}, []string{"ADDED 7"}},
		{"sent as ADDED, but the client has an older one", []*unstructured.Unstructured{pod("7")},
			[]watch.Event{event(watch.Added, pod("8"))}, []string{"ADDED 7", "MODIFIED 8"}},
		{"a deleted object comes back", []*unstructured.Unstructured{pod("7")},
			[]watch.Event{event(watch.Deleted, pod("12")), event(watch.Added, pod("7")), event(watch.Added, pod("12"))},
			[]string{"ADDED 7", "DELETED 12"}},
		{"recreated after the delete", []*unstructured.Unstructured{pod("7")},
			[]watch.Event{event(watch.Deleted, pod("12")), event(watch.Added, podWithUID("13", "new"))},
			[]string{"ADDED 7", "DELETED 12", "ADDED 13"}},
		{"the old object's DELETED after the recreated one", []*unstructured.Unstructured{pod("7")},
			[]watch.Event{event(watch.Added, podWithUID("14", "new")), event(watch.Deleted, pod("13")), event(watch.Modified, podWithUID("15", "new"))},
			[]string{"ADDED 7", "ADDED 14", "MODIFIED 15"}},
		{"the old object's DELETED after the recreated one, not selected", []*unstructured.Unstructured{pod("7")},
			[]watch.Event{event(watch.Added, unselectedNew), event(watch.Deleted, pod("13"))},
			[]string{"ADDED 7", "DELETED 14", "DELETED 13"}},
		{"taken from the node and added back", []*unstructured.Unstructured{pod("7")},
			[]watch.Event{event(watch.Deleted, pod("12")), event(watch.Modified, pod("12"))},
			[]string{"ADDED 7", "DELETED 12", "ADDED 12"}},
		{"without a resourceVersion", nil,
			[]watch.Event{event(watch.Modified, pod(""))}, nil},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			w := testWatch(t, test.rows)
			got := receive(w, -1)
			for _, e := range test.events {
				watchhook.Trigger(e, true)
			}
			got = append(got, receive(w, -1)...)
			if !reflect.DeepEqual(got, test.want) {
				t.Errorf("got %v, want %v", got, test.want)
			}
		})
	}
}

// receive returns the next n events of w, or with n < 0 all that come.
func receive(w watch.Interface, n int) []string {
	var got []string
	for len(got) != n {
		select {
		case e := <-w.ResultChan():
			got = append(got, string(e.Type)+" "+e.Object.(*unstructured.Unstructured).GetResourceVersion())
		case <-time.After(200 * time.Millisecond):
			return got
		}
	}
	return got
}
