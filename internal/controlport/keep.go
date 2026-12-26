package controlport

import (
	"sync"
	"time"
)

// repairPause is the shortest time between two looks at the token file.
const repairPause = 5 * time.Second

// Keeper keeps the service's token in its file for as long as the service
// holds the port. The file can be missing: the disk was full at the start, the
// folder was not writable, or somebody deleted it. Repair writes the same
// token again, so programs that already have it are not disturbed.
type Keeper struct {
	port, token string
	log         func(error) // a failed write, and nil when a later one works
	write       func(path, token string) error

	mu      sync.Mutex
	path    string // set once the file was written
	next    time.Time
	failure string
	stopped bool
}

// Keep writes the file. The caller already holds the port.
func Keep(port, token string, log func(error)) *Keeper {
	k := &Keeper{port: port, token: token, log: log, write: Publish}
	k.mu.Lock()
	defer k.mu.Unlock()
	k.put()
	return k
}

// Repair writes the file again if it does not hold the token. The service
// calls it for a refused call and before it answers, so a client that reads
// the file after the refusal finds the token. It looks at the file at most
// once in repairPause, whoever calls.
func (k *Keeper) Repair() {
	k.mu.Lock()
	defer k.mu.Unlock()
	now := time.Now()
	if k.stopped || now.Before(k.next) {
		return
	}
	k.next = now.Add(repairPause)
	if k.path != "" {
		if got, err := ReadToken(k.path); err == nil && got == k.token {
			return
		}
	}
	k.put()
}

// Stop removes the file. The caller still holds the port.
func (k *Keeper) Stop() {
	k.mu.Lock()
	defer k.mu.Unlock()
	k.stopped = true
	if k.path != "" {
		Withdraw(k.path, k.token)
	}
}

func (k *Keeper) put() {
	path, err := TokenFile(k.port)
	if err == nil {
		err = k.write(path, k.token)
	}
	if err != nil {
		if k.failure != err.Error() { // the same failure is logged once
			k.failure = err.Error()
			k.log(err)
		}
		return
	}
	k.path = path
	if k.failure != "" {
		k.failure = ""
		k.log(nil)
	}
}
