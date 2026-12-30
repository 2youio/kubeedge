package storage

import (
	"sync/atomic"
	"testing"
	"time"

	"github.com/agiledragon/gomonkey/v2"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metainternalversion "k8s.io/apimachinery/pkg/apis/meta/internalversion"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/watch"

	v2 "github.com/kubeedge/kubeedge/edge/pkg/metamanager/dao/v2"
	"github.com/kubeedge/kubeedge/edge/pkg/metamanager/metaserver/agent"
)

// openLocalWatch opens a watch from rv offline, and returns it after it has sent the local row.
func openLocalWatch(t *testing.T, r *relistTest, rv string) watch.Interface {
	t.Helper()
	r.localWatchTimes = localWatchTimes{check: 5 * time.Millisecond, spread: 20 * time.Millisecond, maxSpread: 40 * time.Millisecond}
	r.rows = []v2.MetaV2{{Value: localRow}}
	r.connected.Store(false)
	w, err := r.Watch(r.ctx, &metainternalversion.ListOptions{ResourceVersion: rv, Watch: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(w.Stop)
	if e := next(t, w); e.Type != watch.Added {
		t.Fatalf("got %v, want the local row", e)
	}
	stays(t, w, "offline")
	return w
}

// next returns the next event of w, or an empty one if w ended.
func next(t *testing.T, w watch.Interface) watch.Event {
	t.Helper()
	select {
	case e := <-w.ResultChan():
		return e
	case <-time.After(5 * time.Second):
		t.Fatal("no event, and the watch did not end")
		return watch.Event{}
	}
}

func stays(t *testing.T, w watch.Interface, when string) {
	t.Helper()
	select {
	case e, ok := <-w.ResultChan():
		t.Fatalf("%s the local watch sent %v (open: %v)", when, e, ok)
	case <-time.After(150 * time.Millisecond):
	}
}

func TestLocalWatchEndsOnline(t *testing.T) {
	r := newRelistTest(t, "localwatches")
	w := openLocalWatch(t, r, "30")
	r.connected.Store(true)
	if e := next(t, w); e.Type != watch.Error || !apierrors.IsResourceExpired(apierrors.FromObject(e.Object)) {
		t.Fatalf("got %v, want 410 Expired, so that the client lists again", e)
	}
	if e, ok := <-w.ResultChan(); ok {
		t.Errorf("got %v after the 410", e)
	}
	// The row moved the client to resourceVersion 40, and it lists from there.
	if _, err := r.List(r.ctx, &metainternalversion.ListOptions{ResourceVersion: "40"}); err != nil {
		t.Fatal(err)
	}
	if n := r.lists.Load(); n != 1 {
		t.Errorf("%d lists from the cloud, want 1", n)
	}
}

// Such a client gets all objects again when it reopens the watch, so it needs no list.
func TestLocalWatchWithoutListEndsOnline(t *testing.T) {
	r := newRelistTest(t, "unlisteds")
	w := openLocalWatch(t, r, "")
	r.connected.Store(true)
	if e := next(t, w); e.Type != "" {
		t.Fatalf("got %v, want the end of the watch", e)
	}
	if n := r.lists.Load(); n != 0 {
		t.Errorf("%d lists from the cloud, want none", n)
	}
}

// The client must see the refusal, not wait on a watch that gets no events from the cloud.
func TestLocalWatchEndsIfTheListIsRefused(t *testing.T) {
	r := newRelistTest(t, "refuseds")
	w := openLocalWatch(t, r, "30")
	r.rejectLists = true
	r.connected.Store(true)
	if e := next(t, w); e.Type != watch.Error || !apierrors.IsForbidden(apierrors.FromObject(e.Object)) {
		t.Fatalf("got %v, want the refusal", e)
	}
}

// A list from the local store can be newer than what the apiserver has for the resource.
func TestLocalWatchEndsIfTheListIsTooNew(t *testing.T) {
	r := newRelistTest(t, "toonews")
	w := openLocalWatch(t, r, "30")
	r.tooNew = "40"
	r.connected.Store(true)
	if e := next(t, w); e.Type != watch.Error || !apierrors.IsResourceExpired(apierrors.FromObject(e.Object)) {
		t.Fatalf("got %v, want 410 Expired", e)
	}
}

// cloudcore repeats such a list itself, and serves no other node meanwhile.
func TestListOverloadedIsNotRepeated(t *testing.T) {
	overloaded := apierrors.NewTooManyRequests("overloaded", 1)
	if seconds, ok := apierrors.SuggestsClientDelay(cloudError(overloaded)); ok {
		t.Errorf("the client repeats the list after %d s", seconds)
	}
	if seconds, _ := apierrors.SuggestsClientDelay(overloaded); seconds != 1 {
		t.Error("the answer of the cloud was changed in place")
	}
	syncing := apierrors.NewServiceUnavailable("not synced")
	syncing.ErrStatus.Details = &metav1.StatusDetails{RetryAfterSeconds: 5}
	if seconds, _ := apierrors.SuggestsClientDelay(cloudError(syncing)); seconds != 5 {
		t.Errorf("the delay of cloudcore became %d s", seconds)
	}
}

// After a failed watch the list before it may have been a local one, too new for the apiserver.
func TestRetriedWatchAsksForNewestList(t *testing.T) {
	r := newRelistTest(t, "retrieds")
	if _, err := r.List(r.ctx, &metainternalversion.ListOptions{}); err != nil {
		t.Fatal(err)
	}
	r.watchFails = true
	if _, err := r.Watch(r.ctx, &metainternalversion.ListOptions{ResourceVersion: r.listRV}); !apierrors.IsTimeout(err) {
		t.Fatalf("got %v, want a timeout", err)
	}
	r.watchFails = false
	r.tooNew = r.listRV
	if !r.expired(r.listRV) {
		t.Error("the retried watch did not make the client list again")
	}
}

// A reflector repeats a watch after a 429, so that watch must not hide the missed deletes either.
func TestWatchAfterOverloadedListKeepsDeletes(t *testing.T) {
	r := newRelistTest(t, "overloadeds")
	if _, err := r.List(r.ctx, &metainternalversion.ListOptions{}); err != nil {
		t.Fatal(err)
	}
	watchFrom := func() error {
		w, err := r.Watch(r.ctx, &metainternalversion.ListOptions{ResourceVersion: r.listRV})
		if err == nil {
			w.Stop()
		}
		return err
	}
	r.watchFails = true
	if err := watchFrom(); !apierrors.IsTimeout(err) {
		t.Fatalf("got %v, want a timeout", err)
	}
	r.watchFails, r.overloaded = false, true
	for i := 0; i < 2; i++ {
		if err := watchFrom(); !apierrors.IsTooManyRequests(err) {
			t.Fatalf("got %v, want the 429", err)
		}
	}
	r.overloaded = false
	if !r.expired(r.listRV) {
		t.Error("the watch hides objects deleted before it")
	}
}

func TestListTooNewIsNotRepeated(t *testing.T) {
	r := newRelistTest(t, "toonewlists")
	r.tooNew = "50"
	_, err := r.List(r.ctx, &metainternalversion.ListOptions{ResourceVersion: "50"})
	if !apierrors.HasStatusCause(err, metav1.CauseTypeResourceVersionTooLarge) || repeated(err) {
		t.Errorf("got %#v, want an error that makes a reflector list without a resourceVersion at once", err)
	}
}

// All clients may be waiting on local watches, so nobody else would find out that a silent cloud
// answers again.
func TestLocalWatchAsksSilentCloud(t *testing.T) {
	for _, rv := range []string{"", "30"} {
		r := newRelistTest(t, "silents"+rv)
		w := openLocalWatch(t, r, rv)
		var lists atomic.Int32
		lists.Store(r.lists.Load())
		patch := gomonkey.ApplyMethodFunc(agent.DefaultAgent, "Offline", func() bool { return r.lists.Load() == lists.Load() })
		r.connected.Store(true)
		e := next(t, w)
		w.Stop()
		time.Sleep(20 * time.Millisecond)
		patch.Reset()
		if want := map[string]watch.EventType{"": "", "30": watch.Error}[rv]; e.Type != want {
			t.Errorf("from %q: got %v, want %q", rv, e, want)
		}
	}
}

// Told to list again too early, the client would replace what it has with the local objects.
func TestLocalWatchStaysUntilTheListIsHere(t *testing.T) {
	r := newRelistTest(t, "waitings")
	w := openLocalWatch(t, r, "30")
	r.listFails.Store(true)
	r.connected.Store(true)
	stays(t, w, "without a list from the cloud")
	if r.lists.Load() == 0 {
		t.Error("the list was not tried")
	}
	r.connected.Store(false)
	time.Sleep(50 * time.Millisecond)
	r.listFails.Store(false)
	stays(t, w, "offline again")
	r.connected.Store(true)
	if e := next(t, w); e.Type != watch.Error {
		t.Fatalf("got %v, want 410 Expired", e)
	}
}
