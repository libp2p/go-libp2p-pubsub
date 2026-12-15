package pubsub

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/core/protocol"
	"github.com/libp2p/go-msgio/pbio"

	pb "github.com/libp2p/go-libp2p-pubsub/pb"
)

// reconnectMock is a remote gossipsub peer driven by the test. It keeps one
// outbound stream to each remote and hands every received RPC to onRead.
type reconnectMock struct {
	onRead func(*pb.RPC)

	mu       sync.Mutex
	w        pbio.WriteCloser
	incoming []network.Stream

	resetIncoming atomic.Bool
}

func newReconnectMock(ctx context.Context, h host.Host, onRead func(*pb.RPC)) *reconnectMock {
	m := &reconnectMock{onRead: onRead}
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

		if m.resetIncoming.Load() {
			_ = s.Reset()
			return
		}

		r := pbio.NewDelimitedReader(s, 1024*1024)
		for {
			var rpc pb.RPC
			if err := r.ReadMsg(&rpc); err != nil {
				return
			}
			m.onRead(&rpc)
		}
	})
	return m
}

func (m *reconnectMock) send(t *testing.T, rpc *pb.RPC) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.w.WriteMsg(rpc); err != nil {
		t.Errorf("error writing RPC: %s", err)
	}
}

func (m *reconnectMock) incomingCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.incoming)
}

// resetOutbound forgets the outbound stream, as a restarted peer does.
func (m *reconnectMock) resetOutbound() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.w.Close()
	m.w = nil
}

func reconnectTopics(n int) []string {
	topics := make([]string, n)
	for i := range topics {
		topics[i] = fmt.Sprintf("topic-%d", i)
	}
	return topics
}

func subscribeRPC(topics []string) *pb.RPC {
	rpc := &pb.RPC{}
	for _, topic := range topics {
		sub := true
		rpc.Subscriptions = append(rpc.Subscriptions, &pb.RPC_SubOpts{Subscribe: &sub, Topicid: &topic})
	}
	return rpc
}

func graftRPC(topics []string) *pb.RPC {
	ctl := &pb.ControlMessage{}
	for _, topic := range topics {
		ctl.Graft = append(ctl.Graft, &pb.ControlGraft{TopicID: &topic})
	}
	return &pb.RPC{Control: ctl}
}

func pruneRPC(topics []string, backoff uint64) *pb.RPC {
	ctl := &pb.ControlMessage{}
	for _, topic := range topics {
		ctl.Prune = append(ctl.Prune, &pb.ControlPrune{TopicID: &topic, Backoff: &backoff})
	}
	return &pb.RPC{Control: ctl}
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func routerState[T any](ps *PubSub, f func(gs *GossipSubRouter) T) T {
	res := make(chan T)
	ps.eval <- func() { res <- f(ps.rt.(*GossipSubRouter)) }
	return <-res
}

type reconnectScoreFixture struct {
	ps     *PubSub
	remote *reconnectMock
	a, b   host.Host
	topics []string

	mu         sync.Mutex
	subscribed map[string]bool
	prunes     int
}

func newReconnectScoreFixture(t *testing.T, n int) *reconnectScoreFixture {
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	hosts := getDefaultHosts(t, 2)
	f := &reconnectScoreFixture{a: hosts[0], b: hosts[1], topics: reconnectTopics(n), subscribed: map[string]bool{}}

	ps, err := NewGossipSub(ctx, f.a, WithPeerScore(
		&PeerScoreParams{
			AppSpecificScore:       func(peer.ID) float64 { return 0 },
			BehaviourPenaltyWeight: -1,
			BehaviourPenaltyDecay:  ScoreParameterDecay(time.Minute),
			DecayInterval:          DefaultDecayInterval,
			DecayToZero:            DefaultDecayToZero,
			RetainScore:            time.Hour,
		},
		&PeerScoreThresholds{GossipThreshold: -100, PublishThreshold: -500, GraylistThreshold: -1000},
	))
	if err != nil {
		t.Fatal(err)
	}
	f.ps = ps
	for _, topic := range f.topics {
		if _, err := ps.Subscribe(topic); err != nil {
			t.Fatal(err)
		}
	}

	f.remote = newReconnectMock(ctx, f.b, func(rpc *pb.RPC) {
		f.mu.Lock()
		defer f.mu.Unlock()
		for _, sub := range rpc.GetSubscriptions() {
			f.subscribed[sub.GetTopicid()] = sub.GetSubscribe()
		}
		f.prunes += len(rpc.GetControl().GetPrune())
	})
	return f
}

func (f *reconnectScoreFixture) pruneCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.prunes
}

func (f *reconnectScoreFixture) score() float64 {
	return routerState(f.ps, func(gs *GossipSubRouter) float64 { return gs.score.Score(f.b.ID()) })
}

func (f *reconnectScoreFixture) inMesh() int {
	return routerState(f.ps, func(gs *GossipSubRouter) int {
		n := 0
		for _, peers := range gs.mesh {
			if _, ok := peers[f.b.ID()]; ok {
				n++
			}
		}
		return n
	})
}

// connectAndPrune connects the remote, waits for A's hello, then PRUNEs every
// topic and waits until A has recorded a backoff for each.
func (f *reconnectScoreFixture) connectAndPrune(t *testing.T) {
	connect(t, f.a, f.b)
	waitFor(t, "hello", func() bool {
		f.mu.Lock()
		defer f.mu.Unlock()
		return len(f.subscribed) == len(f.topics)
	})
	f.remote.send(t, subscribeRPC(f.topics))
	f.remote.send(t, pruneRPC(f.topics, 60))
	waitFor(t, "backoffs", func() bool {
		return routerState(f.ps, func(gs *GossipSubRouter) int {
			n := 0
			for _, topic := range f.topics {
				if _, ok := gs.backoff[topic][f.b.ID()]; ok {
					n++
				}
			}
			return n
		}) == len(f.topics)
	})
}

func (f *reconnectScoreFixture) closeAndWaitForDrop(t *testing.T) {
	f.a.Peerstore().ClearAddrs(f.b.ID())
	if err := f.b.Network().ClosePeer(f.a.ID()); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "A to drop the peer", func() bool {
		return routerState(f.ps, func(gs *GossipSubRouter) bool { _, ok := gs.peers[f.b.ID()]; return !ok })
	})
}

func (f *reconnectScoreFixture) reconnectAndGraft(t *testing.T) {
	f.closeAndWaitForDrop(t)
	f.rejoinAndGraft(t)
}

func (f *reconnectScoreFixture) rejoinAndGraft(t *testing.T) {
	f.remote.resetOutbound()
	connect(t, f.a, f.b)
	waitFor(t, "hello", func() bool { return f.remote.incomingCount() == 2 })
	f.remote.send(t, subscribeRPC(f.topics))
	f.remote.send(t, graftRPC(f.topics))
}

// checkGraftsHandledWithoutPenalty waits until every GRAFT was answered with a
// PRUNE or accepted into the mesh.
func (f *reconnectScoreFixture) checkGraftsHandledWithoutPenalty(t *testing.T) {
	t.Helper()
	waitFor(t, "every GRAFT to be handled", func() bool { return f.pruneCount()+f.inMesh() >= len(f.topics) })
	if score := f.score(); score != 0 {
		t.Fatalf("expected no behaviour penalty for GRAFTs backed off in an earlier connection, got score %f", score)
	}
}

func TestGossipsubNoPenaltyForGraftAfterReconnectWithinPeerBackoff(t *testing.T) {
	f := newReconnectScoreFixture(t, 10)
	f.connectAndPrune(t)
	f.reconnectAndGraft(t)
	f.checkGraftsHandledWithoutPenalty(t)
	if n := f.inMesh(); n != 0 {
		t.Fatalf("expected the peer not to be in the mesh during the backoff, got %d topics", n)
	}

	// The refused GRAFTs refreshed the backoff in the current connection.
	f.remote.send(t, graftRPC(f.topics))
	waitFor(t, "PRUNE for every second GRAFT", func() bool { return f.pruneCount() >= 2*len(f.topics) })
	if score := f.score(); score >= 0 {
		t.Fatalf("expected a behaviour penalty for GRAFTs inside the backoff refreshed in this connection, got score %f", score)
	}
}

func TestGossipsubNoPenaltyForGraftAfterPruneWhilePeerHasNoOutboundStream(t *testing.T) {
	f := newReconnectScoreFixture(t, 10)
	connect(t, f.a, f.b)
	waitFor(t, "hello", func() bool {
		f.mu.Lock()
		defer f.mu.Unlock()
		return len(f.subscribed) == len(f.topics)
	})
	f.remote.send(t, subscribeRPC(f.topics))
	f.closeAndWaitForDrop(t)

	routerState(f.ps, func(gs *GossipSubRouter) struct{} {
		gs.handlePrune(f.b.ID(), pruneRPC(f.topics, 60).Control)
		return struct{}{}
	})
	n := routerState(f.ps, func(gs *GossipSubRouter) int {
		n := 0
		for _, topic := range f.topics {
			if _, ok := gs.backoff[topic][f.b.ID()]; ok {
				n++
			}
		}
		return n
	})
	if n != len(f.topics) {
		t.Fatalf("expected a backoff on every topic, got %d", n)
	}

	f.rejoinAndGraft(t)
	waitFor(t, "a PRUNE for every GRAFT", func() bool { return f.pruneCount() >= len(f.topics) })
	if score := f.score(); score != 0 {
		t.Fatalf("expected no behaviour penalty for GRAFTs inside a backoff recorded without an outbound stream, got score %f", score)
	}
	if n := f.inMesh(); n != 0 {
		t.Fatalf("expected the peer not to be in the mesh during the backoff, got %d topics", n)
	}
}

func (f *reconnectScoreFixture) backoffExpiry() map[string]time.Time {
	return routerState(f.ps, func(gs *GossipSubRouter) map[string]time.Time {
		res := make(map[string]time.Time, len(f.topics))
		for _, topic := range f.topics {
			res[topic] = gs.backoff[topic][f.b.ID()]
		}
		return res
	})
}

// waitForBackoffRefresh waits until every backoff expires later than before.
func (f *reconnectScoreFixture) waitForBackoffRefresh(t *testing.T, before map[string]time.Time) map[string]time.Time {
	t.Helper()
	var after map[string]time.Time
	waitFor(t, "GRAFTs to refresh the backoffs", func() bool {
		after = f.backoffExpiry()
		for topic, expire := range after {
			if !expire.After(before[topic]) {
				return false
			}
		}
		return true
	})
	return after
}

func TestGossipsubPenaltyForGraftWhileConnectedPeerHasNoOutboundStream(t *testing.T) {
	f := newReconnectScoreFixture(t, 10)
	f.remote.resetIncoming.Store(true)
	connect(t, f.a, f.b)

	waitFor(t, "A to give up the outbound stream of a connected peer", func() bool {
		if f.remote.incomingCount() < MaxBackoffAttempts {
			return false
		}
		return routerState(f.ps, func(gs *GossipSubRouter) bool {
			_, ok := gs.p.peers[f.b.ID()]
			return !ok && gs.p.host.Network().Connectedness(f.b.ID()) == network.Connected
		})
	})

	f.remote.send(t, subscribeRPC(f.topics))
	f.remote.send(t, pruneRPC(f.topics, 60))
	waitFor(t, "backoffs", func() bool {
		return routerState(f.ps, func(gs *GossipSubRouter) int {
			n := 0
			for _, topic := range f.topics {
				if _, ok := gs.backoff[topic][f.b.ID()]; ok {
					n++
				}
			}
			return n
		}) == len(f.topics)
	})

	expiry := f.backoffExpiry()
	for range 2 {
		f.remote.send(t, graftRPC(f.topics))
		expiry = f.waitForBackoffRefresh(t, expiry)
	}
	if score := f.score(); score >= 0 {
		t.Fatalf("expected a behaviour penalty for repeated GRAFTs inside a refreshed backoff of a connected peer, got score %f", score)
	}
}

func TestGossipsubStaleBackoffRemovedWithBackoff(t *testing.T) {
	f := newReconnectScoreFixture(t, 3)
	f.connectAndPrune(t)
	f.closeAndWaitForDrop(t)

	type counts struct{ stale, left int }
	got := routerState(f.ps, func(gs *GossipSubRouter) counts {
		stale := len(gs.staleBackoff)
		for _, topic := range f.topics {
			gs.backoff[topic][f.b.ID()] = time.Now().Add(-3 * GossipSubHeartbeatInterval)
		}
		gs.heartbeatTicks = 0
		gs.clearBackoff()
		return counts{stale, len(gs.backoff) + len(gs.staleBackoff)}
	})
	if got.stale != len(f.topics) {
		t.Fatalf("expected a stale backoff on every topic after the outbound stream closed, got %d", got.stale)
	}
	if got.left != 0 {
		t.Fatalf("expected the stale marks to be removed with the expired backoffs, %d entries left", got.left)
	}
}

func TestGossipsubPenaltyForGraftDuringBackoffWithoutReconnect(t *testing.T) {
	f := newReconnectScoreFixture(t, 10)
	f.connectAndPrune(t)

	f.remote.send(t, graftRPC(f.topics))

	waitFor(t, "PRUNE for every refused GRAFT", func() bool { return f.pruneCount() >= len(f.topics) })
	if score := f.score(); score >= 0 {
		t.Fatalf("expected a behaviour penalty for GRAFTs during a backoff of this connection, got score %f", score)
	}
	if n := f.inMesh(); n != 0 {
		t.Fatalf("expected the peer not to be in the mesh during the backoff, got %d topics", n)
	}
}
