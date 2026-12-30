package yamux

import (
	"github.com/metacubex/sing/common"
	"sync"
	"time"
)

// IdlePolicy is shared by sessions on a single server listener. Zero timeout
// enables observation only. The lock order is streamLock followed by mu.
type IdlePolicy struct {
	timeout time.Duration
	mu      sync.Mutex
	live    map[*Session]struct{}
	closed  uint64
}

func NewIdlePolicy(timeout time.Duration) *IdlePolicy {
	return &IdlePolicy{timeout: timeout, live: make(map[*Session]struct{})}
}

type IdleStats struct {
	TimeoutSeconds float64     `json:"timeoutSeconds"`
	Sessions       int         `json:"sessions"`
	Active         int         `json:"activeSessions"`
	Empty          int         `json:"emptySessions"`
	Streams        int         `json:"streams"`
	EmptyOver      map[int]int `json:"emptyAtLeastSeconds"`
	Closed         uint64      `json:"idleClosesTotal"`
}

func (p *IdlePolicy) Stats() IdleStats {
	p.mu.Lock()
	list := make([]*Session, 0, len(p.live))
	for s := range p.live {
		list = append(list, s)
	}
	v := IdleStats{TimeoutSeconds: p.timeout.Seconds(), Closed: p.closed, EmptyOver: map[int]int{15: 0, 30: 0, 45: 0, 60: 0, 120: 0}}
	p.mu.Unlock()
	for _, s := range list {
		s.streamLock.Lock()
		n, since, closed := len(s.streams), s.emptySince, s.IsClosed()
		s.streamLock.Unlock()
		if closed {
			continue
		}
		v.Sessions++
		if n > 0 {
			v.Active++
			v.Streams += n
			continue
		}
		v.Empty++
		age := time.Since(since)
		for t := range v.EmptyOver {
			if age >= time.Duration(t)*time.Second {
				v.EmptyOver[t]++
			}
		}
	}
	return v
}

type policyProvider interface{ YamuxIdlePolicy() *IdlePolicy }

func (s *Session) observeServer() {
	provider, ok := common.Cast[policyProvider](s.conn)
	if !ok {
		return
	}
	p := provider.YamuxIdlePolicy()
	if p == nil {
		return
	}
	s.streamLock.Lock()
	defer s.streamLock.Unlock()
	s.policy = p
	p.mu.Lock()
	p.live[s] = struct{}{}
	p.mu.Unlock()
	s.armIdle()
}

// All timer transitions and stream registration share streamLock. A stopped
// callback may already be queued, so it must also match its generation.
func (s *Session) armIdle() {
	if s.policy == nil || s.IsClosed() || s.retiring {
		return
	}
	s.emptySince = time.Now()
	if d := s.policy.timeout; d > 0 {
		s.generation++
		gen := s.generation
		s.idleTimer = time.AfterFunc(d, func() { s.expireIdle(gen) })
	}
}
func (s *Session) cancelIdle() {
	if s.idleTimer != nil {
		s.idleTimer.Stop()
		s.idleTimer = nil
		s.generation++
	}
}
func (s *Session) expireIdle(gen uint64) {
	s.streamLock.Lock()
	if s.idleTimer == nil || gen != s.generation || len(s.streams) != 0 || s.IsClosed() {
		s.streamLock.Unlock()
		return
	}
	s.retiring = true
	s.idleTimer = nil
	s.streamLock.Unlock()
	// Close waits for the receive loop, so do not hold streamLock here.
	_ = s.Close()
}

func (s *Session) stopObservation() {
	if p := s.policy; p != nil {
		s.cancelIdle()
		p.mu.Lock()
		delete(p.live, s)
		if s.retiring {
			p.closed++
		}
		p.mu.Unlock()
	}
}
