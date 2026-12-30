package pubsub

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/peer"

	pb "github.com/libp2p/go-libp2p-pubsub/pb"
)

const testWindow = 400 * time.Millisecond

func requestParams() GossipSubParams {
	params := DefaultGossipSubParams()
	params.IWantWindow = testWindow
	params.OfferTTL = 30 * time.Second
	params.MaxOffersPerPeer = 100
	return params
}

// fakePeer is a peer that subscribes to a topic, records the RPCs that it gets, and otherwise does
// only what the test tells it to.
type fakePeer struct {
	host.Host
	topic string
	stop  context.CancelFunc

	mu       sync.Mutex
	write    func(*pb.RPC)
	received []receivedRPC
}

type receivedRPC struct {
	*pb.RPC
	at time.Time
}

func newFakePeer(ctx context.Context, t *testing.T, h host.Host, topic string) *fakePeer {
	f := &fakePeer{Host: h, topic: topic}
	ctx, f.stop = context.WithCancel(ctx)
	newMockGS(ctx, t, h, func(writeMsg func(*pb.RPC), rpc *pb.RPC) {
		f.mu.Lock()
		defer f.mu.Unlock()
		if f.write == nil {
			f.write = writeMsg
			writeMsg(&pb.RPC{Subscriptions: []*pb.RPC_SubOpts{{Subscribe: proto.Bool(true), Topicid: &topic}}})
		}
		f.received = append(f.received, receivedRPC{proto.Clone(rpc).(*pb.RPC), time.Now()})
	})
	return f
}

func (f *fakePeer) disconnect() {
	f.stop()
	f.Close()
}

func (f *fakePeer) send(rpc *pb.RPC) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.write(rpc)
}

func (f *fakePeer) announce(mids ...string) {
	f.send(&pb.RPC{Control: &pb.ControlMessage{Ihave: []*pb.ControlIHave{{TopicID: &f.topic, MessageIDs: mids}}}})
}

func (f *fakePeer) push(data ...string) {
	rpc := &pb.RPC{}
	for _, d := range data {
		rpc.Publish = append(rpc.Publish, &pb.Message{Topic: &f.topic, Data: []byte(d)})
	}
	f.send(rpc)
}

// requests returns the times of the RPCs that requested the message.
func (f *fakePeer) requests(mid string) (times []time.Time) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, rpc := range f.received {
		for _, iwant := range rpc.GetControl().GetIwant() {
			if slices.Contains(iwant.GetMessageIDs(), mid) {
				times = append(times, rpc.at)
			}
		}
	}
	return times
}

func (f *fakePeer) gotIDontWant(mid string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, rpc := range f.received {
		for _, idontwant := range rpc.GetControl().GetIdontwant() {
			if slices.Contains(idontwant.GetMessageIDs(), mid) {
				return true
			}
		}
	}
	return false
}

// stopSending gives the peer a send queue that nothing is sent from.
func (f *fakePeer) stopSending(ps *PubSub) *rpcQueue {
	q := newRpcQueue(10)
	withGSRouter(ps, func(gs *GossipSubRouter) { gs.p.peers[f.ID()] = q })
	return q
}

// newNodeWithFakePeers returns a router that is subscribed to a topic and connected to n fake peers.
// The ID of a message is its data.
func newNodeWithFakePeers(ctx context.Context, t *testing.T, n int, opts ...Option) (*PubSub, []*fakePeer) {
	const topic = "test"
	hosts := getDefaultHosts(t, n+1)
	opts = append([]Option{
		WithMessageIdFn(func(m *pb.Message) string { return string(m.Data) }),
		WithMessageSignaturePolicy(StrictNoSign),
	}, opts...)
	ps := getGossipsub(ctx, hosts[0], opts...)
	mustSubscribe(t, ps, topic)
	peers := make([]*fakePeer, n)
	for i, h := range hosts[1:] {
		peers[i] = newFakePeer(ctx, t, h, topic)
		connect(t, hosts[0], h)
	}
	// let a heartbeat pass, so that the next one is a second away
	time.Sleep(time.Second + 200*time.Millisecond)
	return ps, peers
}

// storedRequests returns the number of messages and peers that the router stores for its requests.
func storedRequests(ps *PubSub) (n int) {
	withGSRouter(ps, func(gs *GossipSubRouter) {
		gs.requests.Lock()
		defer gs.requests.Unlock()
		n = len(gs.requests.messages) + len(gs.requests.offers) + len(gs.requests.full)
	})
	return n
}

func TestRequestParams(t *testing.T) {
	for name, change := range map[string]func(params *GossipSubParams){
		"OfferTTL":            func(params *GossipSubParams) { params.OfferTTL = 0 },
		"MaxOffersPerPeer":    func(params *GossipSubParams) { params.MaxOffersPerPeer = 0 },
		"IWantWindow":         func(params *GossipSubParams) { params.IWantWindow = -1 },
		"RequestQueueTimeout": func(params *GossipSubParams) { params.RequestQueueTimeout = -1 },
	} {
		params := requestParams()
		change(&params)
		if params.validate() == nil {
			t.Errorf("expected an error for the wrong value of %s", name)
		}
	}
}

func TestRequestFromOneAnnouncerAtATime(t *testing.T) {
	synctestTest(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		_, peers := newNodeWithFakePeers(ctx, t, 3, WithGossipSubParams(requestParams()))

		type request struct {
			p  *fakePeer
			at time.Time
		}
		requests := func() (all []request) {
			for _, p := range peers {
				for _, at := range p.requests("msg") {
					all = append(all, request{p, at})
				}
			}
			slices.SortFunc(all, func(a, b request) int { return a.at.Compare(b.at) })
			return all
		}

		for _, p := range peers {
			p.announce("msg")
		}
		time.Sleep(5*testWindow - 50*time.Millisecond)

		// five windows, five requests: each peer once, then again in the same order
		all := requests()
		if len(all) != 5 {
			t.Fatalf("expected 5 requests, got %d", len(all))
		}
		for i, r := range all[1:] {
			if gap := r.at.Sub(all[i].at); gap < testWindow || gap > testWindow+20*time.Millisecond {
				t.Errorf("expected request %d to be one window after the last one, not %s", i+1, gap)
			}
		}
		if all[0].p == all[1].p || all[1].p == all[2].p || all[0].p == all[2].p {
			t.Error("expected the first three requests to go to different peers")
		}
		if all[3].p != all[0].p || all[4].p != all[1].p {
			t.Error("expected the next requests to go to the peers asked longest ago")
		}

		// no more requests once the message has arrived
		all[4].p.push("msg")
		time.Sleep(3 * testWindow)
		if n := len(requests()); n != 5 {
			t.Errorf("expected no requests after the message arrived, got %d", n-5)
		}
	})
}

// Among peers that are equal, the router picks at random.
func TestRetriesGoToSeveralPeers(t *testing.T) {
	synctestTest(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		_, peers := newNodeWithFakePeers(ctx, t, 4, WithGossipSubParams(requestParams()))

		mids := make([]string, 60)
		for i := range mids {
			mids[i] = fmt.Sprint(i)
		}
		for _, p := range peers {
			p.announce(mids...)
			time.Sleep(20 * time.Millisecond)
		}
		time.Sleep(testWindow)

		// the first peer was asked for all messages
		for i, p := range peers[1:] {
			n := 0
			for _, mid := range mids {
				n += len(p.requests(mid))
			}
			if n == 0 || n == len(mids) {
				t.Errorf("expected peer %d to be asked for some of the messages, got %d", i+1, n)
			}
		}
	})
}

func TestRequestSamePeerAgain(t *testing.T) {
	synctestTest(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		params := requestParams()
		_, peers := newNodeWithFakePeers(ctx, t, 1, WithGossipSubParams(params))

		// the peer keeps announcing the message, and answers only so many requests for it
		for range 10 {
			peers[0].announce("msg")
			time.Sleep(testWindow)
		}
		if n := len(peers[0].requests("msg")); n != params.GossipRetransmission {
			t.Errorf("expected %d requests, got %d", params.GossipRetransmission, n)
		}
	})
}

func TestRequestAfterDisconnect(t *testing.T) {
	synctestTest(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		params := requestParams()
		params.RequestQueueTimeout = testWindow // it ends when the peers are gone
		ps, peers := newNodeWithFakePeers(ctx, t, 2, WithGossipSubParams(params))

		peers[0].announce("msg")
		time.Sleep(20 * time.Millisecond)
		peers[1].announce("msg")
		time.Sleep(20 * time.Millisecond)
		peers[0].disconnect()
		time.Sleep(20 * time.Millisecond)

		if n := len(peers[0].requests("msg")); n != 1 {
			t.Errorf("expected 1 request to the first announcer, got %d", n)
		}
		if n := len(peers[1].requests("msg")); n != 1 {
			t.Errorf("expected 1 request to the other one as soon as the first is gone, got %d", n)
		}

		withGSRouter(ps, func(gs *GossipSubRouter) { gs.p.peers[peers[1].ID()] = newRpcQueue(0) }) // takes nothing
		peers[1].announce("dropped")
		time.Sleep(20 * time.Millisecond)
		peers[1].disconnect()
		time.Sleep(20 * time.Millisecond)
		if n := storedRequests(ps); n != 2 {
			t.Errorf("expected only the 2 messages to be stored without peers, got %d entries", n)
		}
		time.Sleep(time.Second)
		if n := storedRequests(ps); n != 0 {
			t.Errorf("expected nothing to be stored after a heartbeat without peers, got %d entries", n)
		}
	})
}

func TestRequestWaitsInSendQueue(t *testing.T) {
	synctestTest(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		ps, peers := newNodeWithFakePeers(ctx, t, 2, WithGossipSubParams(requestParams()))

		peers[0].stopSending(ps)
		peers[0].announce("msg")
		time.Sleep(20 * time.Millisecond)
		peers[1].announce("msg")
		time.Sleep(3 * testWindow)

		if n := len(peers[1].requests("msg")); n != 0 {
			t.Errorf("expected no other request while the first waits in the send queue, got %d", n)
		}
	})
}

func TestRequestDroppedByFullSendQueue(t *testing.T) {
	synctestTest(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		ps, peers := newNodeWithFakePeers(ctx, t, 2, WithGossipSubParams(requestParams()))

		var queue *rpcQueue
		withGSRouter(ps, func(gs *GossipSubRouter) {
			queue = gs.p.peers[peers[0].ID()]
			gs.p.peers[peers[0].ID()] = newRpcQueue(0) // takes nothing
		})

		// the first announcer can't be asked: the router doesn't keep trying, and asks the other one
		peers[0].announce("a", "b")
		time.Sleep(20 * time.Millisecond)
		withGSRouter(ps, func(gs *GossipSubRouter) {
			if n := gs.iasked[peers[0].ID()]; n != 2 {
				t.Errorf("expected 1 attempt for each of the 2 messages, got %d in all", n)
			}
		})
		peers[1].announce("a")
		time.Sleep(20 * time.Millisecond)
		if n := len(peers[1].requests("a")); n != 1 {
			t.Errorf("expected 1 request to the other announcer, got %d", n)
		}

		// and the first one again at the next heartbeat
		withGSRouter(ps, func(gs *GossipSubRouter) { gs.p.peers[peers[0].ID()] = queue })
		time.Sleep(time.Second)
		if n := len(peers[0].requests("b")); n == 0 {
			t.Error("expected the dropped request to be sent after the next heartbeat")
		}

		peers[0].push("a", "b")

		// when the router has another offer, it turns to that peer at once
		peers[1].announce("c")
		time.Sleep(20 * time.Millisecond)
		peers[0].announce("c")
		time.Sleep(20 * time.Millisecond)
		withGSRouter(ps, func(gs *GossipSubRouter) { gs.p.peers[peers[0].ID()] = newRpcQueue(0) })
		time.Sleep(testWindow)
		if n := len(peers[1].requests("c")); n != 2 {
			t.Errorf("expected 2 requests to the only announcer that can be asked, got %d", n)
		}
	})
}

// A request that waits in the send queue goes to another peer after the timeout, and not to both.
func TestWithdrawStuckRequest(t *testing.T) {
	const timeout = 200 * time.Millisecond
	for _, tc := range []struct {
		name  string
		other time.Duration // when the second peer announces the message
		asked time.Duration // when it is asked
	}{
		{"offered before the timeout", 100 * time.Millisecond, timeout},
		{"offered after the timeout", 300 * time.Millisecond, 2 * timeout},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctestTest(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				params := requestParams()
				params.RequestQueueTimeout = timeout
				ps, peers := newNodeWithFakePeers(ctx, t, 2, WithGossipSubParams(params))
				q := peers[0].stopSending(ps)

				start := time.Now()
				peers[0].announce("msg", "only here")
				time.Sleep(tc.other)
				if mids := queuedRequests(q); len(mids) != 2 {
					t.Fatalf("expected 2 requests in the queue, got %v", mids)
				}
				peers[1].announce("msg")
				time.Sleep(5*timeout/2 - tc.other) // the window of the second peer is still open

				times := peers[1].requests("msg")
				if len(times) != 1 {
					t.Fatalf("expected 1 request to the second peer, got %d", len(times))
				}
				if d := times[0].Sub(start); d < tc.asked || d > tc.asked+20*time.Millisecond {
					t.Errorf("expected the request after %s, got %s", tc.asked, d)
				}
				if mids := queuedRequests(q); !slices.Equal(mids, []string{"only here"}) {
					t.Errorf("expected only the request without another offer in the queue, got %v", mids)
				}

				peers[1].push("only here")
				time.Sleep(2 * timeout) // the next timeout finds nothing to request
			})
		})
	}
}

// A request keeps its place in the send queue as long as the router can't ask the other peer.
func TestStuckRequestStays(t *testing.T) {
	const timeout = 200 * time.Millisecond
	msg := &Message{Message: &pb.Message{Topic: proto.String("test"), Data: []byte("msg")}}
	for name, tc := range map[string]struct {
		before, after func(gs *GossipSubRouter, other peer.ID)
	}{
		"limit of requests reached": {
			before: func(gs *GossipSubRouter, other peer.ID) { gs.iasked[other] = gs.params.MaxIHaveLength },
			after:  func(gs *GossipSubRouter, other peer.ID) { delete(gs.iasked, other) },
		},
		"other got an IDONTWANT": {
			before: func(gs *GossipSubRouter, other peer.ID) {
				gs.requests.messages["msg"].declined = map[peer.ID]time.Time{other: time.Now()}
			},
			after: func(gs *GossipSubRouter, _ peer.ID) { gs.requests.messages["msg"].declined = nil },
		},
		"copy in validation": {
			before: func(gs *GossipSubRouter, _ peer.ID) { gs.requests.arrived([]*Message{msg}) },
			after:  func(gs *GossipSubRouter, _ peer.ID) { gs.requests.RejectMessage(msg, RejectValidationThrottled) },
		},
	} {
		t.Run(name, func(t *testing.T) {
			synctestTest(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				params := requestParams()
				params.RequestQueueTimeout = timeout
				ps, peers := newNodeWithFakePeers(ctx, t, 2, WithGossipSubParams(params))
				q := peers[0].stopSending(ps)

				peers[0].announce("msg")
				time.Sleep(timeout / 4)
				peers[1].announce("msg")
				time.Sleep(timeout / 4)
				withGSRouter(ps, func(gs *GossipSubRouter) { tc.before(gs, peers[1].ID()) })
				time.Sleep(2 * timeout)
				if mids := queuedRequests(q); len(mids) != 1 {
					t.Errorf("expected the request to stay in the queue, got %v", mids)
				}

				withGSRouter(ps, func(gs *GossipSubRouter) { tc.after(gs, peers[1].ID()) })
				time.Sleep(3 * timeout / 4)
				if n := len(peers[1].requests("msg")); n != 1 {
					t.Errorf("expected 1 request to the other peer after the next timeout, got %d", n)
				}
			})
		})
	}
}

// A request that waits until its offer is too old isn't sent any more.
func TestWithdrawLateRequest(t *testing.T) {
	for name, ttl := range map[string]time.Duration{
		"offer dropped by a heartbeat": 850 * time.Millisecond, // the next one comes after 900 ms
		"offer too old":                time.Second,
	} {
		t.Run(name, func(t *testing.T) {
			synctestTest(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				params := requestParams()
				params.RequestQueueTimeout = 200 * time.Millisecond
				params.OfferTTL = ttl
				ps, peers := newNodeWithFakePeers(ctx, t, 1, WithGossipSubParams(params))
				q := peers[0].stopSending(ps)

				peers[0].announce("msg")
				time.Sleep(950 * time.Millisecond)
				if mids := queuedRequests(q); len(mids) != 1 {
					t.Fatalf("expected the request to wait, got %v", mids)
				}
				time.Sleep(100 * time.Millisecond)
				if mids := queuedRequests(q); len(mids) != 0 {
					t.Errorf("expected no request in the queue, got %v", mids)
				}
				time.Sleep(time.Second)
				if n := storedRequests(ps); n != 0 {
					t.Errorf("expected nothing to be stored, got %d entries", n)
				}
			})
		})
	}
}

// The timeout counts from when the request was queued, not from an earlier request to the same peer.
func TestWithdrawSecondRequest(t *testing.T) {
	synctestTest(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		const timeout = 3 * testWindow / 2
		params := requestParams()
		params.RequestQueueTimeout = timeout
		ps, peers := newNodeWithFakePeers(ctx, t, 2, WithGossipSubParams(params))

		start := time.Now()
		peers[0].announce("msg") // the first request is sent at once
		time.Sleep(20 * time.Millisecond)
		q := peers[0].stopSending(ps)
		time.Sleep(testWindow)
		if n := len(queuedRequests(q)); n != 1 {
			t.Fatalf("expected the second request to wait in the queue, got %d", n)
		}
		peers[1].announce("msg")
		time.Sleep(timeout + 50*time.Millisecond)

		times := peers[1].requests("msg")
		if len(times) != 1 {
			t.Fatalf("expected 1 request to the second peer, got %d", len(times))
		}
		if d := times[0].Sub(start); d < testWindow+timeout {
			t.Errorf("expected the request after %s, got %s", testWindow+timeout, d)
		}
	})
}

func TestRequestLimitPerHeartbeat(t *testing.T) {
	synctestTest(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		params := requestParams()
		params.IWantWindow = 10 * time.Second
		params.MaxIHaveLength = 2
		_, peers := newNodeWithFakePeers(ctx, t, 1, WithGossipSubParams(params))

		mids := []string{"a", "b", "c"}
		requested := func() (n int) {
			for _, mid := range mids {
				n += len(peers[0].requests(mid))
			}
			return n
		}

		peers[0].announce("a")
		peers[0].announce("b", "c")
		time.Sleep(20 * time.Millisecond)
		if n := requested(); n != 2 {
			t.Errorf("expected 2 requests within a heartbeat, got %d", n)
		}
		time.Sleep(time.Second)
		if n := requested(); n != 3 {
			t.Errorf("expected the last request after the next heartbeat, got %d requests", n)
		}
	})
}

// What allowed a request when the message was announced may have changed when the window ends.
func TestRetryChecksAgain(t *testing.T) {
	for name, change := range map[string]func(gs *GossipSubRouter, p peer.ID){
		"topic left":    func(gs *GossipSubRouter, _ peer.ID) { gs.Leave("test") },
		"score too low": func(gs *GossipSubRouter, _ peer.ID) { gs.gossipThreshold = 1 },
		"message seen":  func(gs *GossipSubRouter, _ peer.ID) { gs.p.markSeen("msg") },
		"offer too old": func(gs *GossipSubRouter, _ peer.ID) { gs.params.OfferTTL = testWindow / 2 },
		"peer filtered": func(gs *GossipSubRouter, _ peer.ID) {
			gs.p.peerFilter = func(peer.ID, string) bool { return false }
		},
		"no stream":       func(gs *GossipSubRouter, p peer.ID) { delete(gs.peers, p) },
		"nothing changed": nil,
	} {
		t.Run(name, func(t *testing.T) {
			synctestTest(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				ps, peers := newNodeWithFakePeers(ctx, t, 1, WithGossipSubParams(requestParams()))

				peers[0].announce("msg")
				time.Sleep(20 * time.Millisecond)
				expected := 2
				if change != nil {
					withGSRouter(ps, func(gs *GossipSubRouter) { change(gs, peers[0].ID()) })
					expected = 1
				}
				time.Sleep(testWindow)
				if n := len(peers[0].requests("msg")); n != expected {
					t.Errorf("expected %d requests, got %d", expected, n)
				}
			})
		})
	}
}

func TestRetriesToOnePeerShareAnRPC(t *testing.T) {
	synctestTest(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		_, peers := newNodeWithFakePeers(ctx, t, 2, WithGossipSubParams(requestParams()))

		mids := []string{"a", "b", "c"}
		for _, p := range peers {
			p.announce(mids...)
			time.Sleep(20 * time.Millisecond)
		}
		time.Sleep(testWindow)

		for _, p := range peers {
			p.mu.Lock()
			rpcs := 0
			for _, rpc := range p.received {
				if len(rpc.GetControl().GetIwant()) > 0 {
					rpcs++
				}
			}
			p.mu.Unlock()
			if rpcs != 1 {
				t.Errorf("expected all requests to a peer in 1 RPC, got %d", rpcs)
			}
			for _, mid := range mids {
				if n := len(p.requests(mid)); n != 1 {
					t.Errorf("expected 1 request for message %s, got %d", mid, n)
				}
			}
		}
	})
}

// A peer promises to answer only if the request has been sent to it, no copy has arrived by then, and the
// peer hasn't got an IDONTWANT for the message.
func TestRequestPromise(t *testing.T) {
	synctestTest(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		ps, peers := newNodeWithFakePeers(ctx, t, 3, WithGossipSubParams(requestParams()), WithPeerScore(
			&PeerScoreParams{AppSpecificScore: func(peer.ID) float64 { return 0 }, DecayInterval: time.Second, DecayToZero: 0.01},
			&PeerScoreThresholds{GossipThreshold: -1, PublishThreshold: -2, GraylistThreshold: -3}))
		expectPromises := func(when string, expected ...int) {
			t.Helper()
			withGSRouter(ps, func(gs *GossipSubRouter) {
				gs.gossipTracer.Lock()
				defer gs.gossipTracer.Unlock()
				for i, e := range expected {
					if n := len(gs.gossipTracer.peerPromises[peers[i].ID()]); n != e {
						t.Errorf("%s: expected %d promises of peer %d, got %d", when, e, i, n)
					}
				}
			})
		}

		slow := newRpcQueue(10)
		withGSRouter(ps, func(gs *GossipSubRouter) {
			gs.p.peers[peers[0].ID()] = newRpcQueue(0) // takes nothing
			gs.p.peers[peers[2].ID()] = slow           // sends nothing by itself
		})
		peers[0].announce("msg")
		time.Sleep(20 * time.Millisecond)
		peers[1].announce("msg")
		time.Sleep(20 * time.Millisecond)
		peers[2].announce("late")
		time.Sleep(20 * time.Millisecond)
		expectPromises("dropped, sent, waiting", 0, 1, 0)

		peers[2].announce("validating")
		time.Sleep(20 * time.Millisecond)
		withGSRouter(ps, func(gs *GossipSubRouter) {
			lost := &Message{Message: &pb.Message{Topic: proto.String("test"), Data: []byte("late")}}
			validating := &Message{Message: &pb.Message{Topic: proto.String("test"), Data: []byte("validating")}}
			gs.requests.arrived([]*Message{lost, validating})
			gs.requests.RejectMessage(lost, RejectValidationThrottled)
			for range 2 {
				gs.tracer.SendRPCCompleted(slow.queue.Pop(), peers[2].ID(), 0)
			}
		})
		expectPromises("sent after a copy arrived", 0, 1, 0)
		peers[1].announce("late")
		time.Sleep(testWindow + 20*time.Millisecond)
		expectPromises("sent when no other copy arrived", 0, 2, 0)

		// a peer that has got an IDONTWANT ignores the request
		withGSRouter(ps, func(gs *GossipSubRouter) {
			lost := &Message{Message: &pb.Message{Topic: proto.String("test"), Data: []byte("declined")}}
			gs.requests.arrived([]*Message{lost})
			idontwant := []*pb.ControlIDontWant{{MessageIDs: []string{"declined"}}}
			gs.tracer.SendRPCCompleted(rpcWithControl(nil, nil, nil, nil, nil, idontwant), peers[1].ID(), 0)
			gs.requests.RejectMessage(lost, RejectValidationThrottled)
		})
		peers[1].announce("declined")
		time.Sleep(20 * time.Millisecond)
		if n := len(peers[1].requests("declined")); n != 1 {
			t.Errorf("expected 1 request to the peer that ignores it, got %d", n)
		}
		expectPromises("sent after an IDONTWANT", 0, 2, 0)
	})
}

// Two topics can have a message with the same ID.
func TestOffersInTwoTopics(t *testing.T) {
	synctestTest(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		ps, peers := newNodeWithFakePeers(ctx, t, 2, WithGossipSubParams(requestParams()))
		if _, err := ps.Subscribe("other"); err != nil {
			t.Fatal(err)
		}

		peers[0].announce("msg")
		time.Sleep(20 * time.Millisecond)
		withGSRouter(ps, func(gs *GossipSubRouter) { gs.Leave("test") })
		peers[1].topic = "other"
		peers[1].announce("msg")
		time.Sleep(testWindow)
		if n := len(peers[1].requests("msg")); n != 1 {
			t.Errorf("expected 1 request in the topic that the router is still in, got %d", n)
		}

		// the first peer now announces the message in that topic too
		peers[0].topic = "other"
		peers[0].announce("msg")
		time.Sleep(testWindow)
		if n := len(peers[0].requests("msg")); n != 2 {
			t.Errorf("expected another request to the first peer, got %d in all", n)
		}
	})
}

func TestOfferLimits(t *testing.T) {
	synctestTest(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		params := requestParams()
		params.MaxOffersPerPeer = 2
		ps, peers := newNodeWithFakePeers(ctx, t, 2, WithGossipSubParams(params))

		offers := func() (n int) {
			withGSRouter(ps, func(gs *GossipSubRouter) {
				gs.requests.Lock()
				defer gs.requests.Unlock()
				for _, m := range gs.requests.messages {
					n += len(m.offers)
				}
				counted := 0
				for _, c := range gs.requests.offers {
					counted += c
				}
				if counted != n {
					t.Errorf("counted %d offers of the peers, but %d are stored", counted, n)
				}
			})
			return n
		}

		peers[0].announce("a", "b", "c")
		peers[1].announce("d")
		time.Sleep(20 * time.Millisecond)
		if n := offers(); n != 3 {
			t.Errorf("expected 2 offers of the first peer and 1 of the second, got %d", n)
		}

		// a message that arrives makes room for another offer
		peers[1].push("a", "b")
		time.Sleep(20 * time.Millisecond)
		if n := offers(); n != 1 {
			t.Errorf("expected no offers of the messages that arrived, got %d in all", n)
		}

		// an offer expires HistoryLength heartbeats after the last announcement, as OfferTTL is longer
		ttl := time.Duration(params.HistoryLength) * params.HeartbeatInterval
		time.Sleep(ttl / 2)
		peers[1].announce("d")
		time.Sleep(ttl/2 + params.HeartbeatInterval)
		if n := offers(); n != 1 {
			t.Errorf("expected the renewed offer to be stored, got %d", n)
		}
		time.Sleep(ttl)
		if n := offers(); n != 0 {
			t.Errorf("expected all offers to expire, got %d", n)
		}
		withGSRouter(ps, func(gs *GossipSubRouter) {
			gs.requests.Lock()
			defer gs.requests.Unlock()
			if n := len(gs.requests.messages); n != 0 {
				t.Errorf("expected the messages without offers to be forgotten, got %d", n)
			}
		})
	})
}

// blockValidation is an option with which a validation worker is busy with its first message until
// release is called.
func blockValidation() (opt Option, release func()) {
	blocked := make(chan struct{})
	validator := func(context.Context, peer.ID, *Message) bool {
		<-blocked
		return true
	}
	return WithDefaultValidator(validator, WithValidatorInline(true)), func() { close(blocked) }
}

func TestRequestAfterFullValidationQueue(t *testing.T) {
	synctestTest(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		block, release := blockValidation()
		defer release()
		_, peers := newNodeWithFakePeers(ctx, t, 2, WithGossipSubParams(requestParams()), block,
			WithValidateWorkers(1), WithValidateQueueSize(1))

		// one message is being validated, one fills the queue, and the third one is lost, as is another
		// copy of the second
		for _, data := range []string{"first", "second", "third", "second"} {
			peers[0].push(data)
			time.Sleep(20 * time.Millisecond)
		}
		peers[1].announce("first", "second", "third")
		time.Sleep(20 * time.Millisecond)
		for mid, expected := range map[string]int{"first": 0, "second": 0, "third": 1} {
			if n := len(peers[1].requests(mid)); n != expected {
				t.Errorf("expected %d requests for the %s message, got %d", expected, mid, n)
			}
		}

		// the answer is lost too: the next request goes out when the window ends
		peers[0].announce("third")
		peers[1].push("third")
		time.Sleep(testWindow / 2)
		if n := len(peers[0].requests("third")); n != 0 {
			t.Errorf("expected no request within the window, got %d", n)
		}
		time.Sleep(testWindow / 2)
		if n := len(peers[0].requests("third")); n != 1 {
			t.Errorf("expected 1 request after the window, got %d", n)
		}
	})
}

func TestRequestAfterThrottledValidation(t *testing.T) {
	accept := func(context.Context, peer.ID, *Message) bool { return true }
	for name, tc := range map[string]struct {
		opts     []Option
		expected int
	}{
		"no validator ran": {expected: 1},
		// the message stays seen, so an answer would be dropped as a duplicate
		"a validator ran": {opts: []Option{WithDefaultValidator(accept, WithValidatorInline(true))}},
	} {
		t.Run(name, func(t *testing.T) {
			synctestTest(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				ps, peers := newNodeWithFakePeers(ctx, t, 2, append(tc.opts, WithGossipSubParams(requestParams()),
					WithValidateWorkers(1), WithValidateThrottle(0))...) // no validation in the background
				blocked := make(chan struct{})
				block := func(context.Context, peer.ID, *Message) bool {
					<-blocked
					return true
				}
				mustSubscribe(t, ps, "blocking")
				if err := ps.RegisterTopicValidator("blocking", block, WithValidatorInline(true)); err != nil {
					t.Fatal(err)
				}
				if err := ps.RegisterTopicValidator("test", accept); err != nil {
					t.Fatal(err)
				}

				// the first message is being validated, and the second one waits
				peers[0].send(&pb.RPC{Publish: []*pb.Message{{Topic: proto.String("blocking"), Data: []byte("first")}}})
				peers[0].push("second")
				time.Sleep(time.Second)
				peers[1].announce("second")
				time.Sleep(2 * testWindow)
				if n := len(peers[1].requests("second")); n != 0 {
					t.Errorf("expected no request while a copy waits, got %d", n)
				}

				close(blocked)
				time.Sleep(20 * time.Millisecond)
				if n := len(peers[1].requests("second")); n != tc.expected {
					t.Errorf("expected %d requests as soon as the copy is lost, got %d", tc.expected, n)
				}
				time.Sleep(time.Second)
				if n := len(peers[1].requests("second")); tc.expected == 0 && n != 0 {
					t.Errorf("expected no requests later, got %d", n)
				}
			})
		})
	}
}

// After a lost copy, the peers that were told IDONTWANT are asked last.
func TestRequestAfterIDontWant(t *testing.T) {
	synctestTest(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		params := requestParams()
		params.IDontWantMessageThreshold = 1
		ps, peers := newNodeWithFakePeers(ctx, t, 10, WithGossipSubParams(params),
			WithValidateThrottle(0), // loses every message
			WithDefaultValidator(func(context.Context, peer.ID, *Message) bool { return true }))

		// all peers but the one that sent the copy, and those that the mesh has no room for, are told
		peers[0].push("msg")
		time.Sleep(20 * time.Millisecond)
		var told, others []*fakePeer
		for _, p := range peers {
			if p.gotIDontWant("msg") {
				told = append(told, p)
			} else {
				others = append(others, p)
			}
		}
		if len(told) == 0 || len(others) < 2 {
			t.Fatalf("expected an IDONTWANT at some peers, got it at %d of %d", len(told), len(peers))
		}

		for _, p := range told {
			p.announce("msg")
		}
		time.Sleep(20 * time.Millisecond) // the first of them is asked, as nobody else offers it
		for _, p := range others {
			p.announce("msg")
		}
		time.Sleep(time.Duration(len(others)) * (testWindow + 10*time.Millisecond))
		for _, p := range others {
			if n := len(p.requests("msg")); n != 1 {
				t.Errorf("expected 1 request to a peer that wasn't told, got %d", n)
			}
		}
		n := 0
		for _, p := range told {
			n += len(p.requests("msg"))
		}
		if n != 1 {
			t.Errorf("expected 1 request to the peers that were told, got %d", n)
		}

		told[0].disconnect()
		time.Sleep(20 * time.Millisecond)
		withGSRouter(ps, func(gs *GossipSubRouter) {
			gs.requests.Lock()
			defer gs.requests.Unlock()
			if n := len(gs.requests.messages["msg"].declined); n != len(told)-1 {
				t.Errorf("expected %d peers to be left that were told, got %d", len(told)-1, n)
			}
		})
	})
}

// A peer ignores requests until its record of the IDONTWANT expires. If nobody else offers the message,
// the router keeps requesting it from the peer until then, and from then on as often as from others.
func TestRequestUntilIDontWantExpires(t *testing.T) {
	synctestTest(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		params := requestParams()
		params.IDontWantMessageThreshold = 1
		ps, peers := newNodeWithFakePeers(ctx, t, 2, WithGossipSubParams(params),
			WithValidateThrottle(0), // loses every message
			WithDefaultValidator(func(context.Context, peer.ID, *Message) bool { return true }))

		peers[0].push("msg")
		time.Sleep(20 * time.Millisecond)
		if !peers[1].gotIDontWant("msg") {
			t.Fatal("expected an IDONTWANT")
		}
		wait := params.HeartbeatInterval * 11 / 10
		time.Sleep(wait) // a heartbeat doesn't make the router forget the IDONTWANT
		peers[1].announce("msg")
		ttl := time.Duration(params.IDontWantMessageTTL) * params.HeartbeatInterval
		time.Sleep(ttl - wait)
		ignored := len(peers[1].requests("msg"))
		if expected := int((ttl-wait)/testWindow) + 1; ignored != expected {
			t.Errorf("expected %d requests until the IDONTWANT expires, got %d", expected, ignored)
		}
		time.Sleep(time.Duration(params.GossipRetransmission+1) * testWindow)
		if n := len(peers[1].requests("msg")) - ignored; n != params.GossipRetransmission {
			t.Errorf("expected %d requests afterwards, got %d", params.GossipRetransmission, n)
		}

		time.Sleep(time.Duration(params.HistoryLength) * params.HeartbeatInterval)
		if n := storedRequests(ps); n != 0 {
			t.Errorf("expected nothing to be stored in the end, got %d entries", n)
		}
	})
}

// An IDONTWANT can wait in the send queue while the router loses the message and forgets it.
func TestLateIDontWant(t *testing.T) {
	for name, tc := range map[string]struct {
		opts   []Option
		stored int
	}{
		"message lost":     {opts: []Option{WithValidateThrottle(0)}, stored: 1},
		"message accepted": {},
	} {
		t.Run(name, func(t *testing.T) {
			synctestTest(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				params := requestParams()
				params.IDontWantMessageThreshold = 1
				ps, peers := newNodeWithFakePeers(ctx, t, 2, append(tc.opts, WithGossipSubParams(params),
					WithDefaultValidator(func(context.Context, peer.ID, *Message) bool { return true }))...)
				slow := newRpcQueue(10) // sends nothing by itself
				withGSRouter(ps, func(gs *GossipSubRouter) { gs.p.peers[peers[1].ID()] = slow })

				peers[0].push("msg")
				time.Sleep(params.HeartbeatInterval)
				if n := storedRequests(ps); n != 0 {
					t.Fatalf("expected the message to be forgotten, got %d entries", n)
				}
				withGSRouter(ps, func(gs *GossipSubRouter) {
					rpc := slow.queue.Pop()
					if len(rpc.GetControl().GetIdontwant()) != 1 {
						t.Errorf("expected an IDONTWANT to wait, got %v", rpc)
					}
					gs.tracer.SendRPCCompleted(rpc, peers[1].ID(), 0)
				})
				if n := storedRequests(ps); n != tc.stored {
					t.Errorf("expected %d messages with an IDONTWANT, got %d", tc.stored, n)
				}
				time.Sleep(time.Duration(params.IDontWantMessageTTL+1) * params.HeartbeatInterval)
				if n := storedRequests(ps); n != 0 {
					t.Errorf("expected the IDONTWANT to be forgotten, got %d entries", n)
				}
			})
		})
	}
}

// The router requests a message again only when it has lost all copies that it got, in whatever order.
func TestRequestAfterSeveralCopies(t *testing.T) {
	losses := []func(rt *requestTracker, msg *Message){
		func(rt *requestTracker, msg *Message) { rt.RejectMessage(msg, RejectInvalidSignature) },
		func(rt *requestTracker, msg *Message) { rt.DuplicateMessage(msg) },
		func(rt *requestTracker, msg *Message) { rt.RejectMessage(msg, RejectValidationThrottled) },
	}
	for first := range losses {
		synctestTest(t, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			ps, peers := newNodeWithFakePeers(ctx, t, 1, WithGossipSubParams(requestParams()))

			var copies []*Message
			for range losses {
				copies = append(copies, &Message{Message: &pb.Message{Topic: proto.String("test"), Data: []byte("msg")}})
			}
			withGSRouter(ps, func(gs *GossipSubRouter) { gs.requests.arrived(copies) })
			peers[0].announce("msg")
			for i := range losses {
				time.Sleep(20 * time.Millisecond)
				if n := len(peers[0].requests("msg")); n != 0 {
					t.Errorf("expected no request after losing %d copies, got %d", i, n)
				}
				lose := (first + i) % len(losses)
				withGSRouter(ps, func(gs *GossipSubRouter) { losses[lose](gs.requests, copies[lose]) })
			}
			time.Sleep(20 * time.Millisecond)
			if n := len(peers[0].requests("msg")); n != 1 {
				t.Errorf("expected 1 request after losing all copies, got %d", n)
			}
		})
	}
}

// The router requests no other copy of a message that validation has rejected or ignored.
func TestNoRequestAfterVerdict(t *testing.T) {
	for _, verdict := range []ValidationResult{ValidationReject, ValidationIgnore} {
		synctestTest(t, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			ps, peers := newNodeWithFakePeers(ctx, t, 2, WithGossipSubParams(requestParams()),
				WithDefaultValidator(func(context.Context, peer.ID, *Message) ValidationResult { return verdict }))

			for _, p := range peers {
				p.announce("msg")
				time.Sleep(20 * time.Millisecond)
			}
			peers[0].push("msg")
			time.Sleep(20 * time.Millisecond)
			if n := storedRequests(ps); n != 0 {
				t.Errorf("expected nothing to be stored after verdict %d, got %d entries", verdict, n)
			}
			time.Sleep(3 * testWindow)
			if n := len(peers[1].requests("msg")); n != 0 {
				t.Errorf("expected no request after verdict %d, got %d", verdict, n)
			}
		})
	}
}

// The router keeps nothing about its own messages, and nothing about others once they have arrived.
func TestRequestTrackerForgets(t *testing.T) {
	synctestTest(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		ps, peers := newNodeWithFakePeers(ctx, t, 1, WithGossipSubParams(requestParams()))

		ps.Publish("test", []byte("own"))
		peers[0].announce("other")
		time.Sleep(5 * time.Millisecond)
		peers[0].push("other")
		time.Sleep(20 * time.Millisecond)
		if n := storedRequests(ps); n != 0 {
			t.Errorf("expected nothing to be stored, got %d entries", n)
		}

		// a message that a peer has announced before the router publishes it
		peers[0].announce("own and announced")
		time.Sleep(5 * time.Millisecond)
		ps.Publish("test", []byte("own and announced"))
		// or that it publishes while it validates a peer's copy
		withGSRouter(ps, func(gs *GossipSubRouter) {
			gs.requests.arrived([]*Message{{Message: &pb.Message{Topic: proto.String("test"), Data: []byte("own and arrived")}}})
		})
		ps.Publish("test", []byte("own and arrived"))
		time.Sleep(time.Second)
		if n := storedRequests(ps); n != 0 {
			t.Errorf("expected nothing to be stored after a heartbeat, got %d entries", n)
		}
	})
}

// A network in which some nodes are in nobody's mesh gets every message to everyone, and nobody gets
// the answers of several peers.
func TestRequestsInNetwork(t *testing.T) {
	synctestTest(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		const nodes, outside, messages = 20, 5, 20

		hosts := getDefaultHosts(t, nodes)
		var subs []*Subscription
		var psubs []*PubSub
		received := make([]int, nodes) // full copies, written by the event loop of each node
		for i, h := range hosts {
			params := requestParams()
			if i < outside {
				// these nodes only pull
				params.D, params.Dlo, params.Dhi, params.Dout, params.Dscore = 0, 0, 0, 0, 0
			}
			tracer := &mockRawTracer{onRecvRPC: func(rpc *RPC) { received[i] += len(rpc.Publish) }}
			ps := getGossipsub(ctx, h, WithGossipSubParams(params), WithRawTracer(tracer))
			sub, err := ps.Subscribe("test")
			if err != nil {
				t.Fatal(err)
			}
			psubs, subs = append(psubs, ps), append(subs, sub)
		}
		connectAll(t, hosts)
		time.Sleep(2 * time.Second)
		for i := range outside {
			withGSRouter(psubs[i], func(gs *GossipSubRouter) {
				if n := len(gs.mesh["test"]); n != 0 {
					t.Errorf("expected node %d to have no mesh, got %d peers", i, n)
				}
			})
		}

		for i := range messages {
			data := fmt.Appendf(nil, "message %d", i)
			if err := psubs[outside+i%(nodes-outside)].Publish("test", data); err != nil {
				t.Fatal(err)
			}
			for _, sub := range subs {
				assertReceive(t, sub, data)
			}
		}
		time.Sleep(5 * time.Second)
		synctest.Wait()
		for i := range outside {
			if received[i] != messages {
				t.Errorf("expected node %d to get %d copies, got %d", i, messages, received[i])
			}
		}
	})
}
