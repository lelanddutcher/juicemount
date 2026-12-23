package enginehost

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"syscall"
	"time"
)

// One direct helper at a time.
//
// When the app dies, its helper sees that and takes up to 30 s to send the
// writes it still holds. The service comes back at once. A second helper that
// starts in that time confirms new saves, and then the first one writes its
// older bytes over them; it also evicts blocks from the cache folder that the
// second one has pinned.
//
// So each direct helper holds an exclusive lock on one file in the socket
// folder's parent, through a descriptor that it inherits. The system releases
// the lock when the process is gone, however it ended. No helper is launched
// before that.

const helperLockName = "engine-direct.lock"

// predecessorPoll is how often a waiting launch looks at the lock.
const predecessorPoll = 50 * time.Millisecond

// lockHelper waits until no other direct helper of this socket base lives, and
// returns the lock file for the helper to inherit. The caller closes its own
// descriptor after the launch.
func (s *Supervisor) lockHelper() (*os.File, error) {
	base, err := socketBase(s.cfg.SocketBase)
	if err != nil {
		return nil, err
	}
	f, err := os.OpenFile(filepath.Join(base, helperLockName), os.O_RDWR|os.O_CREATE|syscall.O_NOFOLLOW, 0o600)
	if err != nil {
		return nil, fmt.Errorf("engine helper lock: %w", err)
	}
	start := time.Now()
	for waited := false; ; {
		err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
		if err == nil {
			return f, nil
		}
		if !errors.Is(err, syscall.EWOULDBLOCK) && !errors.Is(err, syscall.EINTR) {
			f.Close()
			return nil, fmt.Errorf("engine helper lock: %w", err)
		}
		if !waited {
			waited = true
			s.event(Event{Kind: EventPredecessor})
		}
		if time.Since(start) >= s.cfg.PredecessorWait {
			f.Close()
			return nil, fmt.Errorf("an earlier engine helper still runs after %s", s.cfg.PredecessorWait)
		}
		select {
		case <-s.stopCh:
			f.Close()
			return nil, errors.New("stopped during start")
		case <-time.After(predecessorPoll):
		}
	}
}
