package pubsub

import (
	"context"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
)

func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func outboundQueue(ps *PubSub, p peer.ID) *rpcQueue {
	res := make(chan *rpcQueue)
	ps.eval <- func() { res <- ps.peers[p] }
	return <-res
}

func hasTopicState(ps *PubSub, topic string, p peer.ID) bool {
	res := make(chan bool)
	ps.eval <- func() { _, ok := ps.topics[topic][p]; res <- ok }
	return <-res
}

// The subscriptions of a peer arrive on its stream to us. When our outbound stream to the peer dies while the peer
// stays connected, for example because an old connection closes after the peer has reconnected, the peer does not
// announce them again, so they must be kept.
func TestKeepSubscriptionsWhenOutboundStreamDies(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	const topic = "topic"
	hosts := getDefaultHosts(t, 2)
	psubs := getGossipsubs(ctx, hosts)
	subs := make([]*Subscription, len(psubs))
	for i, ps := range psubs {
		var err error
		if subs[i], err = ps.Subscribe(topic); err != nil {
			t.Fatal(err)
		}
	}
	connect(t, hosts[0], hosts[1])
	a, b := psubs[0], hosts[1].ID()
	eventually(t, "A to list B", func() bool { return slices.Contains(a.ListPeers(topic), b) })

	queue := outboundQueue(a, b)
	for _, c := range hosts[0].Network().ConnsToPeer(b) {
		for _, s := range c.GetStreams() {
			if s.Stat().Direction == network.DirOutbound && strings.HasPrefix(string(s.Protocol()), "/meshsub/") {
				_ = s.Reset()
			}
		}
	}
	eventually(t, "A to replace its outbound stream to B", func() bool { return outboundQueue(a, b) != queue })

	if !hasTopicState(a, topic, b) {
		t.Fatal("A forgot the subscriptions that B sent on its live stream")
	}
	eventually(t, "A to graft B again", func() bool {
		res := make(chan bool)
		a.eval <- func() { _, ok := a.rt.(*GossipSubRouter).mesh[topic][b]; res <- ok }
		return <-res
	})
	if err := a.Publish(topic, []byte("msg")); err != nil {
		t.Fatal(err)
	}
	recvCtx, recvCancel := context.WithTimeout(ctx, 5*time.Second)
	defer recvCancel()
	if _, err := subs[1].Next(recvCtx); err != nil {
		t.Fatalf("B did not receive the message that A published: %v", err)
	}
}

func TestClearSubscriptionsWhenPeerDisconnects(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	const topic = "topic"
	hosts := getDefaultHosts(t, 2)
	psubs := getGossipsubs(ctx, hosts)
	for _, ps := range psubs {
		if _, err := ps.Subscribe(topic); err != nil {
			t.Fatal(err)
		}
	}
	connect(t, hosts[0], hosts[1])
	a, b := psubs[0], hosts[1].ID()
	eventually(t, "A to record B's subscription", func() bool { return hasTopicState(a, topic, b) })

	hosts[0].Peerstore().ClearAddrs(b)
	if err := hosts[1].Network().ClosePeer(hosts[0].ID()); err != nil {
		t.Fatal(err)
	}
	eventually(t, "A to drop B's subscription", func() bool { return !hasTopicState(a, topic, b) })
}
