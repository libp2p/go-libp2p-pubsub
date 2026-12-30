package pubsub

import (
	"context"
	"maps"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/libp2p/go-libp2p/core/peer"

	pb "github.com/libp2p/go-libp2p-pubsub/pb"
)

// gossipRPC is an RPC with gossip that a peer got.
type gossipRPC struct {
	p   peer.ID
	at  time.Duration     // since the heartbeat
	ids map[string]string // message IDs by topic
}

// runSpreadGossip publishes a message in each of two topics, and returns the gossip that ten peers get
// in four steps from the second heartbeat after that. After the first step, it calls change on the event
// loop with the peers that wait for a later one.
func runSpreadGossip(t *testing.T, change func(gs *GossipSubRouter, waiting []peer.ID)) []gossipRPC {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	params := DefaultGossipSubParams()
	// no mesh, so all peers get gossip
	params.D, params.Dlo, params.Dhi, params.Dout, params.Dscore = 0, 0, 0, 0, 0
	params.GossipFactor = 1
	params.GossipSteps = 4

	hosts := getDefaultHosts(t, 11)
	heartbeat := time.Now().Add(params.HeartbeatInitialDelay + 2*params.HeartbeatInterval)
	ps := getGossipsub(ctx, hosts[0], WithGossipSubParams(params),
		WithMessageIdFn(func(m *pb.Message) string { return string(m.Data) }),
		WithPeerScore(
			&PeerScoreParams{AppSpecificScore: func(peer.ID) float64 { return 0 }, AppSpecificWeight: 1, DecayInterval: time.Second, DecayToZero: 0.01},
			&PeerScoreThresholds{GossipThreshold: -1, PublishThreshold: -2, GraylistThreshold: -3}))
	topics := []string{"a", "b"}
	for _, topic := range topics {
		mustSubscribe(t, ps, topic)
	}

	var mu sync.Mutex
	var received []gossipRPC
	for _, h := range hosts[1:] {
		newMockGS(ctx, t, h, func(writeMsg func(*pb.RPC), rpc *pb.RPC) {
			mu.Lock()
			defer mu.Unlock()
			if subs := rpc.GetSubscriptions(); len(subs) > 0 {
				writeMsg(&pb.RPC{Subscriptions: subs}) // subscribe to the same topics
			}
			at := time.Since(heartbeat)
			if ihaves := rpc.GetControl().GetIhave(); len(ihaves) > 0 && at >= 0 {
				ids := make(map[string]string)
				for _, ihave := range ihaves {
					for _, id := range ihave.GetMessageIDs() {
						ids[ihave.GetTopicID()] += id
					}
				}
				received = append(received, gossipRPC{h.ID(), at, ids})
			}
		})
		connect(t, hosts[0], h)
	}

	time.Sleep(time.Until(heartbeat) - params.HeartbeatInterval*11/10)
	for _, topic := range topics {
		if err := ps.Publish(topic, []byte("message in "+topic)); err != nil {
			t.Fatal(err)
		}
	}
	time.Sleep(time.Until(heartbeat) + params.HeartbeatInterval/10)
	var waiting []peer.ID
	for _, h := range hosts[1:] {
		mu.Lock()
		if !slices.ContainsFunc(received, func(rpc gossipRPC) bool { return rpc.p == h.ID() }) {
			waiting = append(waiting, h.ID())
		}
		mu.Unlock()
	}
	withGSRouter(ps, func(gs *GossipSubRouter) { change(gs, waiting) })
	time.Sleep(time.Until(heartbeat) + params.HeartbeatInterval*9/10)

	mu.Lock()
	defer mu.Unlock()
	return received
}

func TestSpreadGossip(t *testing.T) {
	synctestTest(t, func(t *testing.T) {
		received := runSpreadGossip(t, func(*GossipSubRouter, []peer.ID) {})

		peers := make(map[peer.ID]bool)
		perStep := make([]int, 4)
		for _, rpc := range received {
			peers[rpc.p] = true
			if expected := map[string]string{"a": "message in a", "b": "message in b"}; !maps.Equal(rpc.ids, expected) {
				t.Errorf("expected the gossip of both topics in 1 RPC, got %v", rpc.ids)
			}
			step := rpc.at / (250 * time.Millisecond)
			if late := rpc.at % (250 * time.Millisecond); step > 3 || late > 100*time.Millisecond {
				t.Fatalf("expected gossip every quarter of a heartbeat, got it after %s", rpc.at)
			}
			perStep[step]++
		}
		if len(received) != 10 || len(peers) != 10 {
			t.Errorf("expected 1 RPC with gossip for each of 10 peers, got %d for %d peers", len(received), len(peers))
		}
		if slices.Min(perStep) < 2 || slices.Max(perStep) > 3 {
			t.Errorf("expected 2 or 3 peers in each step, got %v", perStep)
		}
	})
}

// What happens after the first step can cancel the later ones, for one peer or for all.
func TestSpreadGossipCancelled(t *testing.T) {
	for name, tc := range map[string]struct {
		change    func(gs *GossipSubRouter, p peer.ID)
		forOthers bool // the other peers still get their gossip
	}{
		"stream closed": {func(gs *GossipSubRouter, p peer.ID) { gs.OnClosedOutboundStream(p) }, true},
		"stream closed and opened again": {func(gs *GossipSubRouter, p peer.ID) {
			proto := gs.peers[p]
			gs.OnClosedOutboundStream(p)
			gs.OnNewOutboundStream(p, proto, &RPC{})
		}, true},
		"score fell": {func(gs *GossipSubRouter, p peer.ID) {
			gs.score.Lock()
			defer gs.score.Unlock()
			gs.score.params.AppSpecificScore = func(q peer.ID) float64 {
				if q == p {
					return -1.5
				}
				return 0
			}
		}, true},
		"next heartbeat came first": {func(gs *GossipSubRouter, _ peer.ID) { gs.heartbeatTicks++ }, false},
	} {
		t.Run(name, func(t *testing.T) {
			synctestTest(t, func(t *testing.T) {
				var cancelled []peer.ID
				received := runSpreadGossip(t, func(gs *GossipSubRouter, waiting []peer.ID) {
					tc.change(gs, waiting[0])
					cancelled = waiting
					if tc.forOthers {
						cancelled = waiting[:1]
					}
				})
				for _, rpc := range received {
					if slices.Contains(cancelled, rpc.p) {
						t.Errorf("expected no gossip for %s, got it after %s", rpc.p, rpc.at)
					}
				}
				if expected := 10 - len(cancelled); len(received) != expected {
					t.Errorf("expected gossip for %d peers, got it for %d", expected, len(received))
				}
			})
		})
	}
}

func TestGossipStepsNeedCache(t *testing.T) {
	for _, steps := range []int{0, 1, 4} {
		params := DefaultGossipSubParams()
		params.GossipSteps = steps
		if err := params.validate(); err != nil {
			t.Error(err)
		}
		params.HistoryGossip = params.HistoryLength
		if err := params.validate(); (err != nil) != (steps > 1) {
			t.Errorf("GossipSteps=%d without a spare slot in the cache: got error %v", steps, err)
		}
	}
}
