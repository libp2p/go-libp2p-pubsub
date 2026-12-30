package pubsub

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/libp2p/go-libp2p/core/peer"

	pb "github.com/libp2p/go-libp2p-pubsub/pb"
)

const testOwnGossipWait = 4

// newPublisher returns a router with n fake peers in its mesh, and one outside the mesh that gets its
// gossip. Nothing leaves the send queues to the peers in the mesh.
func newPublisher(ctx context.Context, t *testing.T, n int) (ps *PubSub, inMesh []*fakePeer, outside *fakePeer) {
	params := DefaultGossipSubParams()
	params.OwnGossipWait = testOwnGossipWait
	ps, peers := newNodeWithFakePeers(ctx, t, n+1, WithGossipSubParams(params))
	inMesh, outside = peers[:n], peers[n]
	withGSRouter(ps, func(gs *GossipSubRouter) {
		gs.mesh["test"] = make(map[peer.ID]struct{})
		for _, f := range inMesh {
			gs.mesh["test"][f.ID()] = struct{}{}
			gs.p.peers[f.ID()] = newRpcQueue(100)
		}
		gs.backoff["test"] = map[peer.ID]time.Time{outside.ID(): time.Now().Add(time.Hour)}
	})
	return ps, inMesh, outside
}

// sendNext takes the next RPC to a peer in the mesh from its send queue, and reports it as sent.
func sendNext(ps *PubSub, f *fakePeer) {
	synctest.Wait() // for the event loop to fill the queue
	withGSRouter(ps, func(gs *GossipSubRouter) {
		rpc := gs.p.peers[f.ID()].queue.Pop()
		gs.tracer.SendRPCCompleted(rpc, f.ID(), 0)
	})
}

// gossipAbout returns the number of times that the peer got an IHAVE for the message.
func (f *fakePeer) gossipAbout(mid string) (n int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, rpc := range f.received {
		for _, ihave := range rpc.GetControl().GetIhave() {
			for _, id := range ihave.GetMessageIDs() {
				if id == mid {
					n++
				}
			}
		}
	}
	return n
}

func TestOwnMessageWaitsForPushes(t *testing.T) {
	for name, tc := range map[string]struct {
		event func(t *testing.T, ps *PubSub, inMesh, outside *fakePeer) // one heartbeat after the publication
		ends  bool                                                      // whether it ends the wait
	}{
		"nothing":   {event: func(*testing.T, *PubSub, *fakePeer, *fakePeer) {}},
		"push sent": {ends: true, event: func(_ *testing.T, ps *PubSub, inMesh, _ *fakePeer) { sendNext(ps, inMesh) }},
		"answer sent": {event: func(t *testing.T, _ *PubSub, _, outside *fakePeer) {
			outside.request("msg")
			time.Sleep(20 * time.Millisecond)
			outside.mu.Lock()
			defer outside.mu.Unlock()
			if last := outside.received[len(outside.received)-1]; len(last.GetPublish()) != 1 {
				t.Error("expected the router to answer a request for the message")
			}
		}},
		"answer dropped": {event: func(_ *testing.T, ps *PubSub, inMesh, _ *fakePeer) {
			withGSRouter(ps, func(gs *GossipSubRouter) { gs.p.peers[inMesh.ID()].maxSize = 1 })
			inMesh.request("msg")
		}},
		"peer gone":         {ends: true, event: func(_ *testing.T, _ *PubSub, inMesh, _ *fakePeer) { inMesh.disconnect() }},
		"IHAVE from peer":   {ends: true, event: func(_ *testing.T, _ *PubSub, _, outside *fakePeer) { outside.announce("msg") }},
		"other IHAVE":       {event: func(_ *testing.T, _ *PubSub, _, outside *fakePeer) { outside.announce("another") }},
		"IDONTWANT of peer": {ends: true, event: func(_ *testing.T, _ *PubSub, _, outside *fakePeer) { outside.dontWant("msg") }},
	} {
		t.Run(name, func(t *testing.T) {
			synctestTest(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				ps, peers, outside := newPublisher(ctx, t, 1)
				if err := ps.Publish("test", []byte("msg")); err != nil {
					t.Fatal(err)
				}

				time.Sleep(time.Second)
				if n := outside.gossipAbout("msg"); n != 0 {
					t.Fatalf("expected no gossip while the push waits, got %d IHAVEs", n)
				}
				tc.event(t, ps, peers[0], outside)
				time.Sleep(time.Second)

				expected, waited := 0, 1
				if tc.ends {
					expected = 1
				} else {
					waited = testOwnGossipWait
				}
				if n := outside.gossipAbout("msg"); n != expected {
					t.Errorf("expected %d IHAVEs after two heartbeats, got %d", expected, n)
				}

				// From then on the message has the usual time in the gossip and in the cache.
				inCache := func() (ok bool) {
					withGSRouter(ps, func(gs *GossipSubRouter) { _, ok = gs.mcache.Get("msg") })
					return ok
				}
				params := DefaultGossipSubParams()
				time.Sleep(time.Duration(waited-3+params.HistoryLength) * time.Second)
				if n := outside.gossipAbout("msg"); n != params.HistoryGossip {
					t.Errorf("expected %d IHAVEs in all, got %d", params.HistoryGossip, n)
				}
				if !inCache() {
					t.Error("expected the message to be still in the cache")
				}
				time.Sleep(time.Second)
				if inCache() {
					t.Error("expected the message to have left the cache")
				}
			})
		})
	}
}

func expectNothingHeld(t *testing.T, ps *PubSub) {
	t.Helper()
	withGSRouter(ps, func(gs *GossipSubRouter) {
		if n := len(gs.ownMessages.held) + len(gs.ownMessages.rpcs); n != 0 {
			t.Errorf("expected no state of released messages, got %d entries", n)
		}
	})
}

func TestOwnMessagesWaitForAllTheirPushes(t *testing.T) {
	synctestTest(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		ps, inMesh, outside := newPublisher(ctx, t, 2)
		for _, data := range []string{"one", "two"} {
			if err := ps.Publish("test", []byte(data)); err != nil {
				t.Fatal(err)
			}
		}

		for _, step := range []struct {
			sentTo   *fakePeer
			one, two int // IHAVEs in all
		}{
			{sentTo: inMesh[0]},
			{sentTo: inMesh[1], one: 1},
			{sentTo: inMesh[0], one: 2},
			{sentTo: inMesh[1], one: 3, two: 1},
		} {
			sendNext(ps, step.sentTo)
			time.Sleep(time.Second)
			if one, two := outside.gossipAbout("one"), outside.gossipAbout("two"); one != step.one || two != step.two {
				t.Errorf("expected %d and %d IHAVEs, got %d and %d", step.one, step.two, one, two)
			}
		}
		expectNothingHeld(t, ps)
	})
}

// The seen cache can forget a message that is still held.
func TestOwnMessagePublishedTwice(t *testing.T) {
	synctestTest(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		ps, inMesh, outside := newPublisher(ctx, t, 1)
		for range 2 {
			topic := "test"
			msg := &Message{Message: &pb.Message{Topic: &topic, Data: []byte("msg")}, ReceivedFrom: ps.host.ID()}
			withGSRouter(ps, func(gs *GossipSubRouter) { gs.Publish(msg) })
		}
		for sent, expected := range []int{0, 1} { // the message waits for the second push
			sendNext(ps, inMesh[0])
			time.Sleep(time.Second)
			if n := outside.gossipAbout("msg"); n != expected {
				t.Errorf("expected %d IHAVEs after sending %d of 2 pushes, got %d", expected, sent+1, n)
			}
		}
		expectNothingHeld(t, ps)
	})
}

func TestOwnMessageWithDroppedPush(t *testing.T) {
	synctestTest(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		ps, inMesh, outside := newPublisher(ctx, t, 1)
		withGSRouter(ps, func(gs *GossipSubRouter) { gs.p.peers[inMesh[0].ID()] = newRpcQueue(0) })
		if err := ps.Publish("test", []byte("msg")); err != nil {
			t.Fatal(err)
		}
		time.Sleep(time.Second)
		if n := outside.gossipAbout("msg"); n != 1 {
			t.Errorf("expected 1 IHAVE, got %d", n)
		}
	})
}

func TestForwardedMessageDoesntWait(t *testing.T) {
	synctestTest(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		_, _, outside := newPublisher(ctx, t, 1)
		outside.push("msg")
		time.Sleep(time.Second)
		if n := outside.gossipAbout("msg"); n != 1 {
			t.Errorf("expected 1 IHAVE, got %d", n)
		}
	})
}

func TestOwnMessageInFanoutDoesntWait(t *testing.T) {
	synctestTest(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		ps, inFanout, outside := newPublisher(ctx, t, 1)
		withGSRouter(ps, func(gs *GossipSubRouter) {
			gs.fanout["test"] = gs.mesh["test"]
			delete(gs.mesh, "test")
			gs.params.D = 1
		})
		if err := ps.Publish("test", []byte("msg")); err != nil {
			t.Fatal(err)
		}
		time.Sleep(time.Second)
		if n := outside.gossipAbout("msg"); n != 1 {
			t.Errorf("expected 1 IHAVE, got %d", n)
		}
		withGSRouter(ps, func(gs *GossipSubRouter) {
			if n := gs.p.peers[inFanout[0].ID()].queue.Len(); n != 1 {
				t.Errorf("expected the push to wait in the send queue, got %d RPCs", n)
			}
		})
	})
}
