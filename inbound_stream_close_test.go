package pubsub

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/protocol"
	"github.com/libp2p/go-msgio/pbio"

	pb "github.com/libp2p/go-libp2p-pubsub/pb"
)

// inboundCloseMock is a remote gossipsub peer driven by the test. It keeps one
// outbound stream to the remote and hands every received RPC to onRead.
type inboundCloseMock struct {
	mu       sync.Mutex
	w        pbio.WriteCloser
	incoming []network.Stream
}

func newInboundCloseMock(ctx context.Context, h host.Host, onRead func(*pb.RPC)) *inboundCloseMock {
	m := &inboundCloseMock{}
	h.SetStreamHandler(protocol.ID("/meshsub/1.2.0"), func(s network.Stream) {
		m.mu.Lock()
		m.incoming = append(m.incoming, s)
		if m.w == nil {
			os, err := h.NewStream(ctx, s.Conn().RemotePeer(), protocol.ID("/meshsub/1.2.0"))
			if err != nil {
				m.mu.Unlock()
				return
			}
			m.w = pbio.NewDelimitedWriter(os)
		}
		m.mu.Unlock()

		r := pbio.NewDelimitedReader(s, 1024*1024)
		for {
			var rpc pb.RPC
			if err := r.ReadMsg(&rpc); err != nil {
				return
			}
			onRead(&rpc)
		}
	})
	return m
}

func (m *inboundCloseMock) send(t *testing.T, rpc *pb.RPC) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.w.WriteMsg(rpc); err != nil {
		t.Errorf("error writing RPC: %s", err)
	}
}

func (m *inboundCloseMock) incomingCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.incoming)
}

func inboundCloseSubscribeRPC(topics []string) *pb.RPC {
	rpc := &pb.RPC{}
	for _, topic := range topics {
		sub := true
		rpc.Subscriptions = append(rpc.Subscriptions, &pb.RPC_SubOpts{Subscribe: &sub, Topicid: &topic})
	}
	return rpc
}

func inboundCloseWaitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

type inboundCloseFixture struct {
	ctx    context.Context
	psA    *PubSub
	remote *inboundCloseMock
	a, b   host.Host
	topic  string

	mu     sync.Mutex
	hellos int
}

func newInboundCloseFixture(t *testing.T) *inboundCloseFixture {
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	hosts := getDefaultHosts(t, 2)
	f := &inboundCloseFixture{ctx: ctx, a: hosts[0], b: hosts[1], topic: "topic"}
	f.psA = getGossipsub(ctx, f.a)
	topic, err := f.psA.Join(f.topic)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = topic.Subscribe(); err != nil {
		t.Fatal(err)
	}
	f.remote = newInboundCloseMock(ctx, f.b, func(rpc *pb.RPC) {
		f.mu.Lock()
		defer f.mu.Unlock()
		if len(rpc.GetSubscriptions()) > 0 {
			f.hellos++
		}
	})

	connect(t, f.a, f.b)
	inboundCloseWaitFor(t, "hello", func() bool {
		f.mu.Lock()
		defer f.mu.Unlock()
		return f.hellos == 1
	})
	f.remote.send(t, inboundCloseSubscribeRPC([]string{f.topic}))
	inboundCloseWaitFor(t, "A to list the peer", func() bool {
		for _, p := range f.psA.ListPeers(f.topic) {
			if p == f.b.ID() {
				return true
			}
		}
		return false
	})
	return f
}

func TestPubsubKeepsSubscriptionsOfInboundStreamOpenedWhileOldOneCloses(t *testing.T) {
	f := newInboundCloseFixture(t)
	topics := []string{f.topic, "topic-y"}
	inTopic := func(topic string) bool {
		res := make(chan bool)
		f.psA.eval <- func() { _, ok := f.psA.topics[topic][f.b.ID()]; res <- ok }
		return <-res
	}

	f.remote.send(t, inboundCloseSubscribeRPC([]string{"topic-old"}))
	inboundCloseWaitFor(t, "A to see the old stream's extra subscription", func() bool { return inTopic("topic-old") })

	f.psA.inboundStreamsMx.Lock()
	oldDone := f.psA.inboundStreams[f.b.ID()].done
	var once sync.Once
	deregistered := make(chan struct{})
	release := make(chan struct{})
	f.psA.testHookInboundDeregistered = func() {
		once.Do(func() {
			close(deregistered)
			select {
			case <-release:
			case <-f.ctx.Done():
			}
		})
	}
	f.psA.inboundStreamsMx.Unlock()

	f.remote.mu.Lock()
	_ = f.remote.w.Close()
	f.remote.mu.Unlock()

	select {
	case <-deregistered:
	case <-time.After(10 * time.Second):
		t.Fatal("the old inbound stream was not deregistered")
	}
	s2, err := f.b.NewStream(f.ctx, f.a.ID(), protocol.ID("/meshsub/1.2.0"))
	if err != nil {
		t.Fatalf("error opening the second stream: %s", err)
	}
	w2 := pbio.NewDelimitedWriter(s2)
	if err := w2.WriteMsg(inboundCloseSubscribeRPC(topics)); err != nil {
		t.Fatalf("error writing RPC: %s", err)
	}
	inboundCloseWaitFor(t, "A to see the second stream's subscriptions", func() bool { return inTopic(topics[1]) })
	close(release)
	<-oldDone
	if err := w2.WriteMsg(inboundCloseSubscribeRPC([]string{"topic-z"})); err != nil {
		t.Fatal(err)
	}
	inboundCloseWaitFor(t, "A to handle the later subscription", func() bool { return inTopic("topic-z") })

	for _, topic := range topics {
		if !inTopic(topic) {
			t.Fatalf("subscription to %s sent on the new inbound stream was lost", topic)
		}
	}
	if inTopic("topic-old") {
		t.Fatal("subscription sent only on the closed inbound stream was kept")
	}
}

func TestPubsubResetsReplacementInboundStreamWhenContextIsCancelled(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	psCtx, psCancel := context.WithCancel(ctx)
	t.Cleanup(psCancel)

	hosts := getDefaultHosts(t, 2)
	a, b := hosts[0], hosts[1]
	psA := getGossipsub(psCtx, a)
	remote := newInboundCloseMock(ctx, b, func(*pb.RPC) {})
	connect(t, a, b)
	inboundCloseWaitFor(t, "the mock to open its outbound stream", func() bool { return remote.incomingCount() == 1 })
	remote.send(t, inboundCloseSubscribeRPC([]string{"topic"}))

	oldDone := func() chan struct{} {
		psA.inboundStreamsMx.Lock()
		defer psA.inboundStreamsMx.Unlock()
		return psA.inboundStreams[b.ID()].done
	}
	inboundCloseWaitFor(t, "A to register the inbound stream", func() bool { return oldDone() != nil })
	old := oldDone()

	release := make(chan struct{})
	t.Cleanup(func() { close(release) })
	psA.inboundStreamsMx.Lock()
	psA.testHookInboundDeregistered = func() { <-release }
	psA.inboundStreamsMx.Unlock()

	s2, err := b.NewStream(ctx, a.ID(), protocol.ID("/meshsub/1.2.0"))
	if err != nil {
		t.Fatalf("error opening the replacement stream: %s", err)
	}
	if err := pbio.NewDelimitedWriter(s2).WriteMsg(inboundCloseSubscribeRPC([]string{"topic"})); err != nil {
		t.Fatal(err)
	}
	inboundCloseWaitFor(t, "A to register the replacement stream", func() bool { return oldDone() != old })

	psCancel()

	_ = s2.SetReadDeadline(time.Now().Add(10 * time.Second))
	if _, err := s2.Read(make([]byte, 1)); !errors.Is(err, network.ErrReset) {
		t.Fatalf("expected the replacement stream to be reset, got %v", err)
	}
}
