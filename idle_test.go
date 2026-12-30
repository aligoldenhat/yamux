package yamux

import (
	"context"
	"net"
	"testing"
	"time"
)

type observedPipe struct {
	net.Conn
	p *IdlePolicy
}

func (c observedPipe) YamuxIdlePolicy() *IdlePolicy { return c.p }

func idlePair(t *testing.T, d time.Duration) (*Session, *Session, *IdlePolicy) {
	t.Helper()
	p := NewIdlePolicy(d)
	a, b := net.Pipe()
	srv, err := Server(observedPipe{a, p}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	client, err := Client(observedPipe{b, p}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { client.Close(); srv.Close() })
	return srv, client, p
}
func TestIdleObservation(t *testing.T) {
	s, _, p := idlePair(t, 0)
	if p.Stats().Empty != 1 || s.idleTimer != nil {
		t.Fatal(p.Stats())
	}
	s.Close()
	if p.Stats().Sessions != 0 || p.Stats().Closed != 0 {
		t.Fatal(p.Stats())
	}
}
func TestIdleLifecycle(t *testing.T) {
	s, c, p := idlePair(t, 150*time.Millisecond)
	gen := s.generation
	local, err := c.OpenStream(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	peer, err := s.AcceptStream()
	if err != nil {
		t.Fatal(err)
	}
	time.Sleep(220 * time.Millisecond)
	if p.Stats().Streams != 1 || s.IsClosed() {
		t.Fatal(p.Stats())
	}
	local.Close()
	peer.Close()
	until := time.Now().Add(time.Second)
	for p.Stats().Empty != 1 && time.Now().Before(until) {
		time.Sleep(time.Millisecond)
	}
	s.expireIdle(gen)
	if s.IsClosed() {
		t.Fatal("stale callback closed new idle interval")
	}
	select {
	case <-s.CloseChan():
	case <-time.After(time.Second):
		t.Fatal("idle timer did not close")
	}
	s.Close()
	if p.Stats().Closed != 1 || p.Stats().Sessions != 0 {
		t.Fatal(p.Stats())
	}
}
func TestIdleAdmissionRace(t *testing.T) {
	for i := 0; i < 50; i++ {
		s, _, _ := idlePair(t, time.Minute)
		gen := s.generation
		start := make(chan struct{})
		done := make(chan struct{})
		go func() { <-start; s.expireIdle(gen); close(done) }()
		close(start)
		err := s.incomingStream(1)
		<-done
		if err == nil && (s.IsClosed() || s.NumStreams() != 1) {
			t.Fatal("accepted stream lost")
		}
		if err != nil && !s.IsClosed() {
			t.Fatal(err)
		}
		s.Close()
	}
}
