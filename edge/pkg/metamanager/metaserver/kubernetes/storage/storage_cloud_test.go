package storage

import (
	"context"
	"testing"
	"time"

	"github.com/agiledragon/gomonkey/v2"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metainternalversion "k8s.io/apimachinery/pkg/apis/meta/internalversion"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/watch"

	v2 "github.com/kubeedge/kubeedge/edge/pkg/metamanager/dao/v2"
	"github.com/kubeedge/kubeedge/edge/pkg/metamanager/metaserver/agent"
	"github.com/kubeedge/kubeedge/edge/pkg/metamanager/metaserver/kubernetes/storage/sqlite/imitator/watchhook"
	"github.com/kubeedge/kubeedge/pkg/metaserver"
)

// The local store holds only the objects that reached this node (KEDEV-1247).
const localRow = `{"apiVersion":"test.io/v1","kind":"Row","metadata":{"name":"row","namespace":"default","resourceVersion":"40"}}`

func TestListConnectedCloudLate(t *testing.T) {
	r := newRelistTest(t, "listlates")
	r.rows = []v2.MetaV2{{Value: localRow}}
	r.listFails.Store(true)
	_, err := r.List(r.ctx, &metainternalversion.ListOptions{})
	if !apierrors.IsTimeout(err) {
		t.Fatalf("got %v, want a timeout the client retries, not the local list", err)
	}
	if s, ok := apierrors.SuggestsClientDelay(err); !ok || s <= 0 {
		t.Error("the timeout does not tell client-go to retry")
	}
}

func TestListConnectedCloudRefuses(t *testing.T) {
	r := newRelistTest(t, "listrefuseds")
	r.rows = []v2.MetaV2{{Value: localRow}}
	list := func() error {
		_, err := r.List(r.ctx, &metainternalversion.ListOptions{})
		return err
	}
	// A list prepared for a client that reopened its watch must not hide the refusal.
	if !r.expired("90") {
		t.Fatal("a reopened watch was accepted")
	}
	r.rejectLists = true
	if err := list(); !apierrors.IsForbidden(err) {
		t.Errorf("got %v, want the cloud's answer", err)
	}
	patch := gomonkey.ApplyMethodFunc(r.Agent, "Apply", func(context.Context, *metaserver.Application) error {
		return agent.RejectedError("connection refused")
	})
	defer patch.Reset()
	if err := list(); err != nil {
		t.Errorf("got %v, want the prepared list, because the cloud has no apiserver", err)
	}
	r.REST.relists = newRelists()
	if err := list(); !apierrors.IsInternalError(err) {
		t.Errorf("got %v, want the cloud's error", err)
	}
}

// An object was deleted before the watch opened, and the cloud does not answer the list that
// follows: the client must not get a watch that hides it.
func TestDeleteBeforeWatchCloudLate(t *testing.T) {
	r := newRelistTest(t, "openrelists")
	rv := r.list()
	obj := &unstructured.Unstructured{}
	obj.SetAPIVersion("test.io/v1")
	obj.SetKind("Openrelist")
	obj.SetNamespace("default")
	obj.SetName("a")
	watchhook.Trigger(watch.Event{Type: watch.Deleted, Object: obj}, false)
	r.listFails.Store(true)
	if _, err := r.Watch(r.ctx, &metainternalversion.ListOptions{ResourceVersion: rv}); !apierrors.IsTimeout(err) {
		t.Fatalf("got %v, want a timeout the client retries", err)
	}
	r.listFails.Store(false)
	if !r.expired(rv) {
		t.Error("the retried watch does not tell the client about the deleted object")
	}
	if r.unread.Load() {
		t.Error("the watch stayed open unread while the list was on its way")
	}
	if r.expired(r.list()) {
		t.Error("refused after a new list")
	}
}

// After a failed page or watch, the client's retry must not hide the objects deleted since its list.
func TestRetryAfterFailureKeepsDeletes(t *testing.T) {
	remove := func(kind string) {
		obj := &unstructured.Unstructured{}
		obj.SetAPIVersion("test.io/v1")
		obj.SetKind(kind)
		obj.SetNamespace("default")
		obj.SetName("a")
		watchhook.Trigger(watch.Event{Type: watch.Deleted, Object: obj}, false)
	}
	t.Run("page", func(t *testing.T) {
		r := newRelistTest(t, "retriedpages")
		r.next = "page-2"
		r.list()
		remove("Retriedpage")
		r.next = ""
		r.listFails.Store(true)
		page := &metainternalversion.ListOptions{Continue: "page-2"}
		if _, err := r.List(r.ctx, page); !apierrors.IsTimeout(err) {
			t.Fatalf("got %v, want a timeout", err)
		}
		r.listFails.Store(false)
		if _, err := r.List(r.ctx, page); err != nil {
			t.Fatal(err)
		}
		if !r.expired("100") {
			t.Error("the client keeps an object deleted between the pages")
		}
	})
	t.Run("watch", func(t *testing.T) {
		r := newRelistTest(t, "retriedwatches")
		rv := r.list()
		r.watchFails = true
		if _, err := r.Watch(r.ctx, &metainternalversion.ListOptions{ResourceVersion: rv}); !apierrors.IsTimeout(err) {
			t.Fatalf("got %v, want a timeout", err)
		}
		lists := r.lists.Load()
		if _, err := r.Watch(r.ctx, &metainternalversion.ListOptions{ResourceVersion: rv}); !apierrors.IsTimeout(err) {
			t.Fatalf("got %v, want a timeout again", err)
		}
		if r.lists.Load() != lists {
			t.Error("a failed watch cost a list from the cloud, which is slow already")
		}
		r.watchFails = false
		// No watch was open meanwhile, so a delete may not have reached the node at all.
		r.listFails.Store(true)
		if _, err := r.Watch(r.ctx, &metainternalversion.ListOptions{ResourceVersion: rv}); !apierrors.IsTimeout(err) {
			t.Fatalf("got %v, want a timeout again", err)
		}
		r.listFails.Store(false)
		if !r.expired(rv) {
			t.Error("the retried watch hides objects deleted before it")
		}
		if r.expired(r.list()) {
			t.Error("refused after a new list")
		}
	})
}

func TestListOfflineServesLocal(t *testing.T) {
	r := newRelistTest(t, "listofflines")
	r.rows = []v2.MetaV2{{Value: localRow}}
	r.connected.Store(false)
	l, err := r.List(r.ctx, &metainternalversion.ListOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if n := len(l.(*unstructured.UnstructuredList).Items); n != 1 {
		t.Errorf("offline list has %d items, want the local row", n)
	}
}

func TestWatchConnectedCloudLate(t *testing.T) {
	r := newRelistTest(t, "watchlates")
	r.rows = []v2.MetaV2{{Value: localRow}}
	r.watchFails = true
	w, err := r.Watch(r.ctx, &metainternalversion.ListOptions{})
	if err == nil {
		w.Stop()
		t.Fatal("the watch fell back to the local store, which gets no events of other objects")
	}
	if !apierrors.IsTimeout(err) {
		t.Errorf("got %v, want a timeout", err)
	}
}

func TestWatchOfflineServesLocal(t *testing.T) {
	r := newRelistTest(t, "watchofflines")
	r.rows = []v2.MetaV2{{Value: localRow}}
	r.connected.Store(false)
	w, err := r.Watch(r.ctx, &metainternalversion.ListOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer w.Stop()
	select {
	case e := <-w.ResultChan():
		if e.Type != watch.Added {
			t.Errorf("got %v, want the local row", e.Type)
		}
	case <-time.After(time.Second):
		t.Error("the offline watch sent no local row")
	}
}

// The connection looks up, but the cloud answers nothing: the node is as good as offline.
func TestSilentCloudServesLocal(t *testing.T) {
	r := newRelistTest(t, "silents")
	r.rows = []v2.MetaV2{{Value: localRow}}
	r.listFails.Store(true)
	r.watchFails = true
	patch := gomonkey.ApplyMethodFunc(agent.DefaultAgent, "Offline", func() bool { return true })
	defer patch.Reset()
	l, err := r.List(r.ctx, &metainternalversion.ListOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if n := len(l.(*unstructured.UnstructuredList).Items); n != 1 {
		t.Errorf("the list has %d items, want the local row", n)
	}
	w, err := r.Watch(r.ctx, &metainternalversion.ListOptions{})
	if err != nil {
		t.Fatal(err)
	}
	w.Stop()
}
