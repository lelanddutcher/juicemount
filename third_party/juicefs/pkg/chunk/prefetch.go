/*
 * JuiceFS, Copyright 2020 Juicedata, Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package chunk

import (
	"sync"
	"sync/atomic"
)

const (
	jmMaxPrefetchWorkers = 32
	jmPrefetchQueueMin   = 10
	jmPrefetchQueueCap   = 64
)

type prefetcher struct {
	sync.Mutex
	cond          *sync.Cond
	queue         []string
	busy          map[string]bool
	op            func(key string)
	targetWorkers int
	liveWorkers   int
	workers       atomic.Int32
}

func clampPrefetchWorkers(n int) int {
	if n < 0 {
		return 0
	}
	if n > jmMaxPrefetchWorkers {
		return jmMaxPrefetchWorkers
	}
	return n
}

func newPrefetcher(parallel int, fetch func(string)) *prefetcher {
	n := clampPrefetchWorkers(parallel)
	p := &prefetcher{
		busy:          make(map[string]bool),
		op:            fetch,
		targetWorkers: n,
	}
	p.cond = sync.NewCond(p)
	p.workers.Store(int32(n))
	p.Lock()
	for p.liveWorkers < p.targetWorkers {
		p.liveWorkers++
		go p.do()
	}
	p.Unlock()
	return p
}

func (p *prefetcher) queueCap() int {
	if p.targetWorkers <= 2 {
		return jmPrefetchQueueMin
	}
	return max(jmPrefetchQueueCap, p.targetWorkers*4)
}

func (p *prefetcher) setWorkers(n int) {
	n = clampPrefetchWorkers(n)
	p.Lock()
	defer p.Unlock()
	p.targetWorkers = n
	p.workers.Store(int32(n))
	if n == 0 && len(p.queue) > 0 {
		for _, k := range p.queue {
			delete(p.busy, k)
		}
		clear(p.queue)
		p.queue = p.queue[:0]
	}
	for p.liveWorkers < p.targetWorkers {
		p.liveWorkers++
		go p.do()
	}
	p.cond.Broadcast()
}

func (p *prefetcher) do() {
	p.Lock()
	defer func() {
		p.liveWorkers--
		p.Unlock()
	}()
	for {
		for len(p.queue) == 0 && p.liveWorkers <= p.targetWorkers {
			p.cond.Wait()
		}
		if p.liveWorkers > p.targetWorkers {
			return
		}
		key := p.queue[0]
		copy(p.queue, p.queue[1:])
		p.queue[len(p.queue)-1] = ""
		p.queue = p.queue[:len(p.queue)-1]
		p.Unlock()

		p.op(key)

		p.Lock()
		delete(p.busy, key)
	}
}

func (p *prefetcher) fetch(key string) {
	p.Lock()
	defer p.Unlock()
	if p.targetWorkers <= 0 {
		return
	}
	if _, ok := p.busy[key]; ok {
		return
	}
	if len(p.queue) >= p.queueCap() {
		return
	}
	p.busy[key] = true
	p.queue = append(p.queue, key)
	p.cond.Signal()
}
