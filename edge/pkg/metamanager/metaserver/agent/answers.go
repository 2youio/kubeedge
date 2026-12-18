package agent

import (
	"context"
	"fmt"
	"sync"
	"time"

	"k8s.io/klog/v2"

	beehiveContext "github.com/kubeedge/beehive/pkg/core/context"
	"github.com/kubeedge/beehive/pkg/core/model"
	connect "github.com/kubeedge/kubeedge/edge/pkg/common/cloudconnection"
	edgemodule "github.com/kubeedge/kubeedge/edge/pkg/common/modules"
)

var (
	// longTimeout is how long a list or a watch waits for the cloud, as long as kube-apiserver's
	// default request timeout: a large list, or a request right after edgecore starts, can take
	// over 10s. A cloud that has answered nothing for as long may be silent.
	longTimeout = 60 * time.Second
	// shortTimeout is how long other requests wait, and all of them when the cloud may be silent.
	shortTimeout = 10 * time.Second
	// lateTimeout is how long an answer still shows that the cloud is only slow.
	lateTimeout = 5 * time.Minute
	// connectionCheck is how often a waiting request looks whether the connection is lost.
	connectionCheck = time.Second
	// lateSyncDelay is how long after a late answer the watches are synced with the cloud.
	lateSyncDelay = time.Second
)

// answers notices a cloud that answers nothing although the connection looks up: edgehub learns
// that a connection is dead only when a write fails, which took over a minute on a busy node.
type answers struct {
	// send replaces beehiveContext.SendSync in tests.
	send func(module string, msg model.Message, timeout time.Duration) (model.Message, error)

	lock sync.Mutex
	// waiting holds when each request was sent that may still be answered, also if its client has gone.
	waiting map[*time.Time]struct{}
	// answered is when the last answered request was sent. The cloud answers in turn, so older
	// ones that are still waiting are lost.
	answered time.Time
	// arrived is when the last answer arrived.
	arrived time.Time
	// silent is when the cloud was found to be silent.
	silent time.Time
}

// Offline reports whether the cloud is out of reach: there is no connection, or the cloud answers
// nothing on it.
func (a *Agent) Offline() bool {
	return !connect.IsConnected() || a.answers.isSilent()
}

// request sends msg to the cloud and waits for its answer. It gives up early when the connection is
// lost or ctx ends. The answer is awaited after that too, to tell a slow cloud from a silent one,
// and late is called if it comes.
func (s *answers) request(ctx context.Context, msg model.Message, long bool, late func()) (model.Message, error) {
	type result struct {
		resp model.Message
		err  error
	}
	send := s.send
	if send == nil {
		send = beehiveContext.SendSync
	}
	timeout := s.timeout(long)
	start := s.sent()
	results := make(chan result) // unbuffered, so that a late answer finds nobody waiting
	gone := make(chan struct{})
	defer close(gone)
	// The client may give up before that, and must not hide a silent cloud.
	check := time.AfterFunc(shortTimeout, func() { s.unanswered(*start) })
	go func() {
		defer check.Stop()
		resp, err := send(edgemodule.EdgeHubModuleName, msg, lateTimeout)
		s.done(start, err == nil)
		select {
		case results <- result{resp, err}:
		case <-gone:
			if err == nil {
				late()
			}
		}
	}()

	timer := time.NewTimer(timeout)
	defer timer.Stop()
	ticker := time.NewTicker(connectionCheck)
	defer ticker.Stop()
	for {
		select {
		case r := <-results:
			return r.resp, r.err
		case <-ticker.C:
			if !connect.IsConnected() {
				return model.Message{}, connect.ErrConnectionLost
			}
		case <-ctx.Done():
			return model.Message{}, ctx.Err()
		case <-timer.C:
			s.unanswered(*start) // check may not have run yet
			return model.Message{}, fmt.Errorf("timeout to get response for message %s after %v", msg.GetID(), timeout)
		}
	}
}

func (s *answers) timeout(long bool) time.Duration {
	s.lock.Lock()
	defer s.lock.Unlock()
	if asked := s.asked(); !long || s.current(s.silent) || !asked.IsZero() && time.Since(asked) >= longTimeout {
		return shortTimeout
	}
	return longTimeout
}

// asked returns since when the cloud has answered nothing although asked, or zero if nothing waits
// that would show it: a request on the present connection, sent after the last one it answered.
func (s *answers) asked() time.Time {
	var oldest time.Time
	for start := range s.waiting {
		if s.current(*start) && start.After(s.answered) && (oldest.IsZero() || start.Before(oldest)) {
			oldest = *start
		}
	}
	if !oldest.IsZero() && oldest.Before(s.arrived) {
		return s.arrived
	}
	return oldest
}

func (s *answers) isSilent() bool {
	s.lock.Lock()
	defer s.lock.Unlock()
	return s.current(s.silent)
}

// current reports whether t is set and belongs to the present connection.
func (s *answers) current(t time.Time) bool {
	return !t.IsZero() && t.After(connect.ConnectedSince())
}

// sent records a new request and returns when it was sent.
func (s *answers) sent() *time.Time {
	s.lock.Lock()
	defer s.lock.Unlock()
	now := time.Now()
	if s.waiting == nil {
		s.waiting = map[*time.Time]struct{}{}
	}
	s.waiting[&now] = struct{}{}
	return &now
}

// done records that the request sent at start was answered or is not awaited any longer.
func (s *answers) done(start *time.Time, answered bool) {
	s.lock.Lock()
	defer s.lock.Unlock()
	delete(s.waiting, start)
	if answered {
		if s.current(s.silent) {
			klog.Info("[metaserver/agent] the cloud answers again")
		}
		s.silent, s.arrived = time.Time{}, time.Now()
		if start.After(s.answered) {
			s.answered = *start
		}
	}
}

// unanswered records that the request sent at start has waited shortTimeout or longer. That shows a silent
// cloud only if nothing was answered for longTimeout before it either: until then, the cloud may
// be busy with a large list.
func (s *answers) unanswered(start time.Time) {
	s.lock.Lock()
	defer s.lock.Unlock()
	asked := s.asked()
	if !asked.IsZero() && start.Sub(asked) >= longTimeout && !s.current(s.silent) {
		s.silent = time.Now()
		klog.Warningf("[metaserver/agent] the cloud has answered no request since %v, taking the node for offline", asked)
	}
}
