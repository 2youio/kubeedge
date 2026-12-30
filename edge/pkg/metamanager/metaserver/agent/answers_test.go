package agent

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/agiledragon/gomonkey/v2"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/util/workqueue"

	"github.com/kubeedge/beehive/pkg/core/model"
	connect "github.com/kubeedge/kubeedge/edge/pkg/common/cloudconnection"
	"github.com/kubeedge/kubeedge/pkg/metaserver"
)

// newAnswersTest returns an agent whose cloud answers a request after the delay cloud returns, or
// never if that is negative. The long timeout is 200ms and the short one 100ms.
func newAnswersTest(t *testing.T, cloud func() time.Duration) *Agent {
	connect.SetConnected(false)
	connect.SetConnected(true)
	patches := gomonkey.NewPatches()
	stop := make(chan struct{})
	a := &Agent{}
	var waiting atomic.Int32
	t.Cleanup(func() {
		close(stop)
		time.Sleep(10 * time.Millisecond)
		for waiting.Load() > 0 {
			time.Sleep(time.Millisecond)
		}
		// The answers' timers read the timeouts under this lock.
		a.answers.lock.Lock()
		defer a.answers.lock.Unlock()
		patches.Reset()
	})
	patches.ApplyGlobalVar(&longTimeout, 200*time.Millisecond).
		ApplyGlobalVar(&shortTimeout, 100*time.Millisecond).
		ApplyGlobalVar(&connectionCheck, 10*time.Millisecond)
	a.answers.send = func(string, model.Message, time.Duration) (model.Message, error) {
		waiting.Add(1)
		defer waiting.Add(-1)
		var answer <-chan time.Time
		if delay := cloud(); delay >= 0 {
			answer = time.After(delay)
		}
		select {
		case <-answer:
			return model.Message{}, nil
		case <-stop:
			return model.Message{}, errors.New("no answer")
		}
	}
	return a
}

func TestSilentCloudIsOffline(t *testing.T) {
	delay := time.Duration(-1)
	var lock sync.Mutex
	a := newAnswersTest(t, func() time.Duration {
		lock.Lock()
		defer lock.Unlock()
		return delay
	})
	if _, err := a.answers.request(context.Background(), model.Message{}, true, func() {}); err == nil || a.Offline() {
		t.Fatalf("after one timeout: err %v, offline %v; it may be a large list on its way", err, a.Offline())
	}
	start := time.Now()
	if _, err := a.answers.request(context.Background(), model.Message{}, true, func() {}); err == nil || !a.Offline() {
		t.Fatalf("after two timeouts in a row: err %v, offline %v", err, a.Offline())
	}
	if waited := time.Since(start); waited >= longTimeout {
		t.Errorf("the second request waited %v, want %v", waited, shortTimeout)
	}
	lock.Lock()
	delay = 0
	lock.Unlock()
	if _, err := a.answers.request(context.Background(), model.Message{}, true, func() {}); err != nil || a.Offline() {
		t.Errorf("after an answer: err %v, offline %v", err, a.Offline())
	}
}

func TestSlowCloudIsNotOffline(t *testing.T) {
	a := newAnswersTest(t, func() time.Duration { return 240 * time.Millisecond })
	for i := 0; i < 4; i++ {
		if _, err := a.answers.request(context.Background(), model.Message{}, true, func() {}); err == nil {
			t.Fatal("the request got the late answer")
		}
		if a.Offline() {
			t.Fatalf("offline after %d late answers", i+1)
		}
	}
}

// A cloud that works through its queue answers all the time, each request long after it was sent.
func TestOverlappingSlowAnswersAreNotOffline(t *testing.T) {
	a := newAnswersTest(t, func() time.Duration { return 340 * time.Millisecond })
	var wg sync.WaitGroup
	for i := 0; i < 40; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, _ = a.answers.request(context.Background(), model.Message{}, true, func() {})
		}()
		time.Sleep(20 * time.Millisecond)
		// The first answers come after 340ms, so only the time after that shows the rule.
		if i > 18 && a.Offline() {
			t.Fatalf("offline %d requests after the first one, while answers arrive", i)
		}
	}
	wg.Wait()
}

func TestParallelTimeoutsAreNotOffline(t *testing.T) {
	a := newAnswersTest(t, func() time.Duration { return -1 })
	var wg sync.WaitGroup
	for i := 0; i < 5; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, _ = a.answers.request(context.Background(), model.Message{}, true, func() {})
		}()
	}
	wg.Wait()
	if a.Offline() {
		t.Error("requests sent together are one sign that the cloud is silent, not several")
	}
}

func TestReconnectForgetsSilence(t *testing.T) {
	a := newAnswersTest(t, func() time.Duration { return -1 })
	for i := 0; i < 2; i++ {
		_, _ = a.answers.request(context.Background(), model.Message{}, true, func() {})
	}
	if !a.Offline() {
		t.Fatal("a silent cloud is not offline")
	}
	connect.SetConnected(false)
	connect.SetConnected(true)
	if a.Offline() {
		t.Error("the silence of the last connection counts for the new one")
	}
	if got := a.answers.timeout(true); got != longTimeout {
		t.Errorf("a request on the new connection waits %v, want %v", got, longTimeout)
	}
}

func TestRequestEndsWhenConnectionIsLost(t *testing.T) {
	a := newAnswersTest(t, func() time.Duration { return -1 })
	longTimeout = time.Minute
	time.AfterFunc(20*time.Millisecond, func() { connect.SetConnected(false) })
	defer connect.SetConnected(true)
	if _, err := a.answers.request(context.Background(), model.Message{}, true, func() {}); !errors.Is(err, connect.ErrConnectionLost) {
		t.Errorf("got %v, want %v", err, connect.ErrConnectionLost)
	}
	if !a.Offline() {
		t.Error("not offline without a connection")
	}
}

// A get waits only shortTimeout, so two in a row do not show that the cloud is silent.
func TestShortTimeoutsTakeLongToBeSilence(t *testing.T) {
	a := newAnswersTest(t, func() time.Duration { return -1 })
	longTimeout = 350 * time.Millisecond
	get := func() { _, _ = a.answers.request(context.Background(), model.Message{}, false, func() {}) }
	for i := 0; i < 2; i++ {
		get()
	}
	if a.Offline() {
		t.Error("offline before the cloud was silent for the long timeout")
	}
	for i := 0; i < 3; i++ {
		get()
	}
	if !a.Offline() {
		t.Error("not offline although the cloud was silent for the long timeout")
	}
}

// A client that gives up before the long timeout would otherwise never get the local store.
func TestClientsThatGiveUpShowSilence(t *testing.T) {
	a := newAnswersTest(t, func() time.Duration { return -1 })
	for i := 0; i < 5; i++ {
		ctx, cancel := context.WithTimeout(context.Background(), 70*time.Millisecond)
		_, err := a.answers.request(ctx, model.Message{}, true, func() {})
		cancel()
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("got %v, want the client's own timeout", err)
		}
	}
	time.Sleep(60 * time.Millisecond) // the last requests reach the short timeout
	if !a.Offline() {
		t.Error("not offline")
	}
}

// The client that sends a shared watch gives up; the one that waits for its result must not fail.
func TestWatchOfClientThatGaveUpIsSentAgain(t *testing.T) {
	var sent atomic.Int32
	a := newAnswersTest(t, func() time.Duration {
		if sent.Add(1) == 1 {
			return -1
		}
		return 0
	})
	apply := func(ctx context.Context) error {
		app, err := a.Generate(createTestRequestContext(), metaserver.Watch, metav1.ListOptions{Watch: true}, nil)
		if err != nil {
			t.Fatal(err)
		}
		return a.Apply(ctx, app)
	}
	ctx, cancel := context.WithCancel(context.Background())
	first, second := make(chan error, 1), make(chan error, 1)
	go func() { first <- apply(ctx) }()
	time.Sleep(30 * time.Millisecond)
	go func() { second <- apply(context.Background()) }()
	time.Sleep(30 * time.Millisecond)
	cancel()
	if err := <-first; err == nil {
		t.Error("the client that gave up got an answer")
	}
	// The answer has no application in it, which shows that the watch was sent again.
	if err := <-second; sent.Load() != 2 {
		t.Errorf("the watch was sent %d times, want 2 (err %v)", sent.Load(), err)
	}
}

// Requests that will never be answered, for example because their connection is lost, show nothing
// about the cloud once it has answered a later one.
func TestLostRequestIsNotSilence(t *testing.T) {
	a := &Agent{}
	ago := func(d time.Duration) *time.Time {
		start := a.answers.sent()
		*start = time.Now().Add(-d)
		return start
	}
	connect.SetConnected(false)
	connect.SetConnected(true)
	ago(time.Hour)
	if got := a.answers.timeout(true); got != longTimeout {
		t.Errorf("a list waits %v because of a request on the last connection, want %v", got, longTimeout)
	}
	patch := gomonkey.ApplyFunc(connect.ConnectedSince, func() time.Time { return time.Now().Add(-2 * time.Hour) })
	defer patch.Reset()
	if got := a.answers.timeout(true); got != shortTimeout {
		t.Errorf("a list waits %v although the cloud left a request unanswered for an hour, want %v", got, shortTimeout)
	}
	a.answers.done(ago(30*time.Minute), true)
	if got := a.answers.timeout(true); got != longTimeout {
		t.Errorf("a list waits %v although the cloud answered a later request, want %v", got, longTimeout)
	}
}

// The cloud would send the events of a watch approved after its client gave up. A client that
// opened the same watch again must keep it.
func TestLateApprovalEndsUnusedWatch(t *testing.T) {
	for _, reopened := range []bool{false, true} {
		var sent atomic.Int32
		a := newAnswersTest(t, func() time.Duration {
			if sent.Add(1) == 1 {
				return 60 * time.Millisecond
			}
			return 0
		})
		synced := make(chan map[string]metaserver.Application, 1)
		patch := gomonkey.ApplyGlobalVar(&lateSyncDelay, 10*time.Millisecond)
		a.watchSyncQueue = workqueue.NewRateLimitingQueue(workqueue.DefaultControllerRateLimiter())
		go func() {
			if _, quit := a.watchSyncQueue.Get(); !quit {
				synced <- a.listWatchApplications()
			}
		}()
		open := func(ctx context.Context) {
			app, err := a.Generate(createTestRequestContext(), metaserver.Watch, metav1.ListOptions{Watch: true}, nil)
			if err != nil {
				t.Fatal(err)
			}
			if err := a.Apply(ctx, app); ctx.Err() != nil {
				a.Abandon(app)
			} else if ctx.Done() != nil {
				t.Fatalf("the watch was not given up: %v", err)
			}
		}
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
		open(ctx)
		cancel()
		if reopened {
			open(context.Background())
		}
		select {
		case apps := <-synced:
			if want := map[bool]int{false: 0, true: 1}[reopened]; len(apps) != want {
				t.Errorf("reopened %v: the cloud is told of %d watches in use, want %d", reopened, len(apps), want)
			}
		case <-time.After(time.Second):
			t.Errorf("reopened %v: the cloud is not told which watches are in use", reopened)
		}
		a.watchSyncQueue.ShutDown()
		patch.Reset()
	}
}

// A delete removes the object's row when it is answered, so it does not end with its client.
func TestOnlyListsAndWatchesEndWithTheirClient(t *testing.T) {
	var sent atomic.Int32
	a := newAnswersTest(t, func() time.Duration { sent.Add(1); return 20 * time.Millisecond })
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	for verb, want := range map[metaserver.ApplicationVerb]int32{metaserver.Delete: 1, metaserver.List: 0, metaserver.Watch: 0} {
		sent.Store(0)
		app, err := a.Generate(createTestRequestContext(), verb, metav1.ListOptions{}, nil)
		if err != nil {
			t.Fatal(err)
		}
		_ = a.Apply(ctx, app)
		if got := sent.Load(); got != want {
			t.Errorf("%s of a client that is gone was sent %d times, want %d", verb, got, want)
		}
	}
}

// Only an answer or a new connection ends the silence, not the end of the last wait for an answer.
func TestSilenceOutlivesTheRequests(t *testing.T) {
	connect.SetConnected(false)
	connect.SetConnected(true)
	patch := gomonkey.ApplyFunc(connect.ConnectedSince, func() time.Time { return time.Now().Add(-time.Hour) })
	defer patch.Reset()
	a := &Agent{}
	first, second := a.answers.sent(), a.answers.sent()
	*first = second.Add(-longTimeout)
	a.answers.unanswered(*second)
	a.answers.done(first, false)
	a.answers.done(second, false)
	if !a.Offline() || a.answers.timeout(true) != shortTimeout {
		t.Error("the cloud counts as answering although it has answered nothing")
	}
	a.answers.done(a.answers.sent(), true)
	if a.Offline() {
		t.Error("the cloud counts as silent although it has answered")
	}
}
