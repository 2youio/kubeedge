package storage

import (
	"context"
	"math/rand"
	"sync"
	"time"

	"k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metainternalversion "k8s.io/apimachinery/pkg/apis/meta/internalversion"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/klog/v2"

	connect "github.com/kubeedge/kubeedge/edge/pkg/common/cloudconnection"
)

// localWatchTimes says when a localWatch ends.
type localWatchTimes struct {
	// check is how often it checks whether the node is online.
	check time.Duration
	// spread is the longest delay before it ends once online, so that the clients of all nodes do
	// not list at once. It doubles up to maxSpread each time the cloud does not send the list.
	spread, maxSpread time.Duration
}

var defaultLocalWatchTimes = localWatchTimes{check: time.Second, spread: 2 * time.Minute, maxSpread: 5 * time.Minute}

// localWatch is a watch of the local store that a client opened while the node was offline. It
// gets only the events of the objects that reach this node, and the cloud does not know about it.
// So it ends once the node is online, and the client lists again (KEDEV-1247).
type localWatch struct {
	watch.Interface
	result chan watch.Event
	done   chan struct{}
	once   sync.Once
}

func (w *localWatch) ResultChan() <-chan watch.Event { return w.result }

func (w *localWatch) Stop() {
	w.once.Do(func() { close(w.done) })
	w.Interface.Stop()
}

// send passes e to the client, and reports whether the client still wants events.
func (w *localWatch) send(ctx context.Context, e watch.Event) bool {
	select {
	case w.result <- e:
		return true
	case <-w.done:
	case <-ctx.Done():
	}
	return false
}

func (r *REST) watchLocal(ctx context.Context, options *metainternalversion.ListOptions) (watch.Interface, error) {
	stored, err := r.Store.Watch(ctx, options)
	if err != nil {
		return nil, err
	}
	w := &localWatch{Interface: stored, result: make(chan watch.Event), done: make(chan struct{})}
	go r.runLocalWatch(ctx, *options, w)
	return w, nil
}

func (r *REST) runLocalWatch(ctx context.Context, options metainternalversion.ListOptions, w *localWatch) {
	defer close(w.result)
	defer w.Stop()
	// A client that watches without a list gets all objects again when it reopens the watch.
	listed := options.ResourceVersion != "" && options.ResourceVersion != "0"
	key := listRequestOf(ctx, &options, "").key
	spread := r.localWatchTimes.spread
	var end time.Time    // when to end, zero while there is no connection
	var asked chan error // the result of a list on its way from the cloud, if any
	var silent bool      // whether there is a connection, but the cloud answers nothing on it
	ticker := time.NewTicker(r.localWatchTimes.check)
	defer ticker.Stop()
	for {
		select {
		case e, ok := <-w.Interface.ResultChan():
			if !ok || !w.send(ctx, e) {
				return
			}
			// client-go lists from the last resourceVersion it has seen.
			if o, err := meta.Accessor(e.Object); err == nil && o.GetResourceVersion() != "" {
				options.ResourceVersion = o.GetResourceVersion()
			}
		case <-ticker.C:
			if !connect.IsConnected() {
				end, spread = time.Time{}, r.localWatchTimes.spread
				continue
			}
			if asked != nil {
				continue
			}
			if r.Agent.Offline() != silent {
				silent = !silent
				end, spread = time.Time{}, r.localWatchTimes.spread
			}
			if end.IsZero() {
				if silent {
					spread /= 4 // only a small list, see below
				}
				end = time.Now().Add(time.Duration(rand.Int63n(int64(spread))))
			}
			if time.Now().Before(end) {
				continue
			}
			if !listed && !silent {
				klog.Infof("[metaserver/reststorage] the node is online again, end the local watch of %s", key)
				return
			}
			// A silent cloud is asked too: nobody else may ask it, and only an answer ends the silence.
			// It gets a small list, as such requests pile up in a cloudcore that hangs.
			asked = make(chan error, 1)
			go func(options metainternalversion.ListOptions, silent bool, asked chan<- error) {
				if !silent {
					// As for a reopened watch: the client keeps what it has until the list is here.
					// It asks for the newest one: the apiserver may not have reached a resourceVersion
					// from the local store, and cloudcore would repeat such a list for up to 40s.
					asked <- r.prepareRelist(ctx, &options, "")
					return
				}
				// Not a copy of options: a list with watch=true would never end in cloudcore.
				_, err := r.listFromCloud(ctx, &metainternalversion.ListOptions{
					LabelSelector: options.LabelSelector,
					FieldSelector: options.FieldSelector,
					Limit:         1,
				})
				asked <- err
			}(options, silent, asked)
		case err := <-asked:
			asked = nil
			switch {
			case silent: // if it has answered, the next tick starts over
			case err == nil:
				klog.Infof("[metaserver/reststorage] the node is online again, the client of the local watch of %s must list again", key)
				w.send(ctx, <-expiredWatch(options.ResourceVersion).ResultChan())
				return
			case refused(err) && !repeated(err):
				w.send(ctx, errorEvent(err.(errors.APIStatus).Status()))
				return
			}
			spread = min(2*spread, r.localWatchTimes.maxSpread)
			end = time.Now().Add(spread/2 + time.Duration(rand.Int63n(int64(spread/2))))
		}
	}
}
