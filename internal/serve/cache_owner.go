package serve

import (
	"context"
	"sync"
	"time"

	"github.com/lelanddutcher/juicemount/cache"
	"github.com/lelanddutcher/juicemount/health"
	"github.com/lelanddutcher/juicemount/internal/cache/pin"
	"github.com/lelanddutcher/juicemount/metadata"
)

// CacheNetworkOwner joins callbacks that can outlive Reachability.Stop or
// NetWatcher.Stop. The Session and Redis client remain live until Stop returns.
type CacheNetworkOwner struct {
	mu               sync.Mutex
	closed           bool
	wg               sync.WaitGroup
	publicationEpoch uint64
	qualified        bool
	session          *cache.Session
	rc               *metadata.RedisClient
	reach            *health.Reachability
	fusePath         string
	onReach          func(online bool)
	cancel           context.CancelFunc
	recoveryDone     chan struct{}
}

// NewCacheNetworkOwner constructs an owner binding cache qualification and
// reachability transitions to auto-offline and metadata admission.
func NewCacheNetworkOwner(s *cache.Session, rc *metadata.RedisClient) *CacheNetworkOwner {
	return &CacheNetworkOwner{session: s, rc: rc}
}

// SetSession installs the cache session after Session construction.
func (o *CacheNetworkOwner) SetSession(s *cache.Session) { o.session = s }

// QualificationChanged updates auto-offline and metadata admission under one
// linearization point without calling back into Session under mu.
func (o *CacheNetworkOwner) QualificationChanged(qualified bool) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.closed {
		qualified = false
	}
	o.publicationEpoch++
	o.qualified = qualified
	if !qualified {
		pin.SetAutoOffline(true, "cache backend unqualified")
	}
	if o.rc != nil {
		o.rc.SetBackendQualified(qualified)
	}
}

// ClosePublication revokes backend qualification and closes further recovery.
func (o *CacheNetworkOwner) ClosePublication() {
	o.mu.Lock()
	o.closed = true
	o.publicationEpoch++
	o.qualified = false
	pin.SetAutoOffline(true, "cache session stopped")
	if o.rc != nil {
		o.rc.SetBackendQualified(false)
	}
	o.mu.Unlock()
}

// RecoveryCandidate snapshots the current publication epoch and readiness.
func (o *CacheNetworkOwner) RecoveryCandidate() (uint64, bool) {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.publicationEpoch, !o.closed && o.qualified
}

// ClearAutoOfflineIfCurrent clears auto-offline only if epoch is still live.
func (o *CacheNetworkOwner) ClearAutoOfflineIfCurrent(epoch uint64) bool {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.closed || !o.qualified || o.publicationEpoch != epoch {
		return false
	}
	pin.SetAutoOffline(false, "")
	return true
}

// RecoverIfSafe clears auto-offline once session, reachability, and FUSE agree.
func (o *CacheNetworkOwner) RecoverIfSafe(fusePath string) bool {
	epoch, qualified := o.RecoveryCandidate()
	if !qualified || !o.session.Qualified() || (o.reach != nil && !o.reach.Reachable()) {
		return false
	}
	if fusePath != "" {
		if verified, _ := pin.FUSEIdentityState(); !verified {
			return false
		}
	}
	return o.ClearAutoOfflineIfCurrent(epoch)
}

func (o *CacheNetworkOwner) callback(fn func()) {
	o.mu.Lock()
	if o.closed {
		o.mu.Unlock()
		return
	}
	o.wg.Add(1)
	o.mu.Unlock()
	defer o.wg.Done()
	fn()
}

func (o *CacheNetworkOwner) start(fusePath string) {
	o.fusePath = fusePath
	o.session.Start()
	if o.reach != nil {
		o.reach.OnChange(func(up bool, reason string) {
			o.callback(func() {
				o.session.SetOnline(up)
				if up {
					o.session.Kick()
					o.rc.TriggerSync()
				} else {
					pin.SetAutoOffline(true, reason)
				}
				if o.onReach != nil {
					o.onReach(up)
				}
			})
		})
		o.reach.Start()
	}
	ctx, cancel := context.WithCancel(context.Background())
	o.cancel = cancel
	o.recoveryDone = make(chan struct{})
	go func() {
		defer close(o.recoveryDone)
		ticker := time.NewTicker(time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
			}
			o.RecoverIfSafe(fusePath)
		}
	}()
}

func (o *CacheNetworkOwner) interfaceChanged() {
	o.callback(func() {
		o.session.SetOnline(false)
		o.session.TransportChanged()
		if o.reach == nil || o.reach.Reachable() {
			o.session.SetOnline(true)
		}
		if err := o.rc.Reconnect(); err == nil {
			o.rc.TriggerSync()
		}
	})
}

// Stop closes publication, halts reachability, and joins all callbacks.
func (o *CacheNetworkOwner) Stop() {
	o.ClosePublication()
	if o.reach != nil {
		o.reach.Stop()
	}
	o.wg.Wait()
	if o.cancel != nil {
		o.cancel()
	}
	if o.recoveryDone != nil {
		<-o.recoveryDone
	}
}
