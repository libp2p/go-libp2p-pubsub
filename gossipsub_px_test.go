package pubsub

import (
	"context"
	"testing"
	"time"

	pb "github.com/libp2p/go-libp2p-pubsub/pb"

	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/core/record"
)

func pxInfo(t *testing.T, h host.Host) *pb.PeerInfo {
	t.Helper()
	env, err := record.Seal(peer.PeerRecordFromAddrInfo(*host.InfoFromHost(h)), h.Peerstore().PrivKey(h.ID()))
	if err != nil {
		t.Fatal(err)
	}
	b, err := env.Marshal()
	if err != nil {
		t.Fatal(err)
	}
	return &pb.PeerInfo{PeerID: []byte(h.ID()), SignedPeerRecord: b}
}

func offeredConnCount(node host.Host, offered []host.Host) int {
	n := 0
	for _, h := range offered {
		if node.Network().Connectedness(h.ID()) == network.Connected {
			n++
		}
	}
	return n
}

// A peer that grafts itself into our mesh and prunes in the same RPC, or in a
// later one, must not get its PX acted on: we never asked it for a mesh link.
func TestPXIgnoredFromSelfGraftingPeer(t *testing.T) {
	testSelfGraftPX(t, false)
}

func TestPXIgnoredFromSelfGraftingPeerSeparateRPC(t *testing.T) {
	testSelfGraftPX(t, true)
}

func testSelfGraftPX(t *testing.T, separateRPC bool) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	hosts := getDefaultHosts(t, 2+3)
	node, attacker, offered := hosts[0], hosts[1], hosts[2:]
	ps := getGossipsub(ctx, node)
	const topic = "t"
	if _, err := ps.Subscribe(topic); err != nil {
		t.Fatal(err)
	}

	done := make(chan struct{})
	started := false
	newMockGS(ctx, t, attacker, func(writeMsg func(*pb.RPC), irpc *pb.RPC) {
		for _, sub := range irpc.GetSubscriptions() {
			if !sub.GetSubscribe() || started {
				continue
			}
			started = true
			px := make([]*pb.PeerInfo, len(offered))
			for i, h := range offered {
				px[i] = pxInfo(t, h)
			}
			graft := &pb.ControlMessage{Graft: []*pb.ControlGraft{{TopicID: sub.Topicid}}}
			prune := &pb.ControlMessage{Prune: []*pb.ControlPrune{{TopicID: sub.Topicid, Peers: px}}}
			if separateRPC {
				writeMsg(&pb.RPC{Subscriptions: []*pb.RPC_SubOpts{{Subscribe: sub.Subscribe, Topicid: sub.Topicid}}, Control: graft})
				writeMsg(&pb.RPC{Control: prune})
			} else {
				writeMsg(&pb.RPC{
					Subscriptions: []*pb.RPC_SubOpts{{Subscribe: sub.Subscribe, Topicid: sub.Topicid}},
					Control:       &pb.ControlMessage{Graft: graft.Graft, Prune: prune.Prune},
				})
			}
			close(done)
		}
	})
	connect(t, node, attacker)

	select {
	case <-done:
	case <-time.After(30 * time.Second):
		t.Fatal("attacker never sent its PRUNE")
	}
	time.Sleep(time.Second) // give any dials time to happen
	if n := offeredConnCount(node, offered); n != 0 {
		t.Fatalf("node dialed %d peers offered by a self-grafting peer, want 0", n)
	}
}

// When the node grafts a peer and that peer answers with PRUNE+PX, the PX is
// acted on: this is the legitimate peer-exchange flow.
func TestPXAcceptedWhenItAnswersOurGraft(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	hosts := getDefaultHosts(t, 2+1)
	node, remote, offered := hosts[0], hosts[1], hosts[2:]
	ps := getGossipsub(ctx, node)
	const topic = "t"
	if _, err := ps.Subscribe(topic); err != nil {
		t.Fatal(err)
	}

	// The remote peer subscribes to the topic but doesn't graft; the node,
	// wanting mesh peers, grafts it at a heartbeat. The remote replies to that
	// GRAFT with a PRUNE carrying PX.
	newMockGS(ctx, t, remote, func(writeMsg func(*pb.RPC), irpc *pb.RPC) {
		for _, sub := range irpc.GetSubscriptions() {
			if sub.GetSubscribe() {
				writeMsg(&pb.RPC{Subscriptions: []*pb.RPC_SubOpts{{Subscribe: sub.Subscribe, Topicid: sub.Topicid}}})
			}
		}
		for _, graft := range irpc.GetControl().GetGraft() {
			writeMsg(&pb.RPC{Control: &pb.ControlMessage{Prune: []*pb.ControlPrune{
				{TopicID: graft.TopicID, Peers: []*pb.PeerInfo{pxInfo(t, offered[0])}},
			}}})
		}
	})
	connect(t, node, remote)

	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		if offeredConnCount(node, offered) == 1 {
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatal("node did not act on PX that answered its own GRAFT")
}

func TestPXIgnoredWhenDisabled(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	hosts := getDefaultHosts(t, 2+1)
	node, remote, offered := hosts[0], hosts[1], hosts[2:]
	ps := getGossipsub(ctx, node, WithAcceptPeerExchange(false))
	const topic = "t"
	if _, err := ps.Subscribe(topic); err != nil {
		t.Fatal(err)
	}
	newMockGS(ctx, t, remote, func(writeMsg func(*pb.RPC), irpc *pb.RPC) {
		for _, sub := range irpc.GetSubscriptions() {
			if sub.GetSubscribe() {
				writeMsg(&pb.RPC{Subscriptions: []*pb.RPC_SubOpts{{Subscribe: sub.Subscribe, Topicid: sub.Topicid}}})
			}
		}
		for _, graft := range irpc.GetControl().GetGraft() {
			writeMsg(&pb.RPC{Control: &pb.ControlMessage{Prune: []*pb.ControlPrune{
				{TopicID: graft.TopicID, Peers: []*pb.PeerInfo{pxInfo(t, offered[0])}},
			}}})
		}
	})
	connect(t, node, remote)

	time.Sleep(5 * time.Second)
	if n := offeredConnCount(node, offered); n != 0 {
		t.Fatalf("node dialed %d PX peers with acceptance disabled, want 0", n)
	}
}

// PX that answers our GRAFT only after GraftFloodThreshold has elapsed is too
// late and is ignored: the expectation expires.
func TestPXIgnoredAfterGraftExpiry(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	hosts := getDefaultHosts(t, 2+1)
	node, remote, offered := hosts[0], hosts[1], hosts[2:]
	params := DefaultGossipSubParams()
	params.GraftFloodThreshold = 500 * time.Millisecond
	params.PruneBackoff = time.Hour // don't re-graft within the test
	ps := getGossipsub(ctx, node, WithGossipSubParams(params))
	const topic = "t"
	if _, err := ps.Subscribe(topic); err != nil {
		t.Fatal(err)
	}

	// On our GRAFT, wait past GraftFloodThreshold, then answer with PRUNE+PX.
	newMockGS(ctx, t, remote, func(writeMsg func(*pb.RPC), irpc *pb.RPC) {
		for _, sub := range irpc.GetSubscriptions() {
			if sub.GetSubscribe() {
				writeMsg(&pb.RPC{Subscriptions: []*pb.RPC_SubOpts{{Subscribe: sub.Subscribe, Topicid: sub.Topicid}}})
			}
		}
		for _, graft := range irpc.GetControl().GetGraft() {
			time.Sleep(1500 * time.Millisecond)
			writeMsg(&pb.RPC{Control: &pb.ControlMessage{Prune: []*pb.ControlPrune{
				{TopicID: graft.TopicID, Peers: []*pb.PeerInfo{pxInfo(t, offered[0])}},
			}}})
		}
	})
	connect(t, node, remote)

	time.Sleep(6 * time.Second)
	if n := offeredConnCount(node, offered); n != 0 {
		t.Fatalf("node acted on PX that arrived after the graft expiry, dialed %d want 0", n)
	}
}

// One GRAFT allows one PX: a second PRUNE+PX from the same peer, with no new
// GRAFT from the node in between, is ignored. The node subscribes before it
// connects, so its one GRAFT comes from the heartbeat.
func TestPXIgnoredWhenRepeatedForOneGraft(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	hosts := getDefaultHosts(t, 2+2)
	node, remote, offered := hosts[0], hosts[1], hosts[2:]
	ps := getGossipsub(ctx, node)
	const topic = "t"
	if _, err := ps.Subscribe(topic); err != nil {
		t.Fatal(err)
	}

	// The remote answers the node's GRAFT with two PRUNEs, each offering a
	// different peer. The first PRUNE also puts the remote in backoff, so the
	// node doesn't graft it again during the test.
	newMockGS(ctx, t, remote, func(writeMsg func(*pb.RPC), irpc *pb.RPC) {
		for _, sub := range irpc.GetSubscriptions() {
			if sub.GetSubscribe() {
				writeMsg(&pb.RPC{Subscriptions: []*pb.RPC_SubOpts{{Subscribe: sub.Subscribe, Topicid: sub.Topicid}}})
			}
		}
		for _, graft := range irpc.GetControl().GetGraft() {
			for _, h := range offered {
				writeMsg(&pb.RPC{Control: &pb.ControlMessage{Prune: []*pb.ControlPrune{
					{TopicID: graft.TopicID, Peers: []*pb.PeerInfo{pxInfo(t, h)}},
				}}})
			}
		}
	})
	connect(t, node, remote)

	deadline := time.Now().Add(30 * time.Second)
	for offeredConnCount(node, offered[:1]) == 0 {
		if time.Now().After(deadline) {
			t.Fatal("node did not act on PX that answered its own GRAFT")
		}
		time.Sleep(100 * time.Millisecond)
	}
	time.Sleep(2 * time.Second) // give a dial for the second PX time to happen
	if n := offeredConnCount(node, offered[1:]); n != 0 {
		t.Fatalf("node acted on a second PX for one GRAFT, dialed %d want 0", n)
	}
}

// PX that answers the GRAFT sent when the node joins a topic is acted on, not
// only PX that answers a heartbeat GRAFT.
func TestPXAcceptedWhenItAnswersJoinGraft(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	hosts := getDefaultHosts(t, 2+1)
	node, remote, offered := hosts[0], hosts[1], hosts[2:]
	ps := getGossipsub(ctx, node)
	// Subscribe to another topic first, so the node sends the remote an RPC
	// that the mock can answer with its own subscription to topic.
	if _, err := ps.Subscribe("other"); err != nil {
		t.Fatal(err)
	}
	const topic = "t"

	announced := false
	newMockGS(ctx, t, remote, func(writeMsg func(*pb.RPC), irpc *pb.RPC) {
		if !announced {
			announced = true
			tp, sub := topic, true
			writeMsg(&pb.RPC{Subscriptions: []*pb.RPC_SubOpts{{Subscribe: &sub, Topicid: &tp}}})
		}
		for _, graft := range irpc.GetControl().GetGraft() {
			writeMsg(&pb.RPC{Control: &pb.ControlMessage{Prune: []*pb.ControlPrune{
				{TopicID: graft.TopicID, Peers: []*pb.PeerInfo{pxInfo(t, offered[0])}},
			}}})
		}
	})
	connect(t, node, remote)

	// Join only once the node knows the remote is in topic, so Join grafts it.
	deadline := time.Now().Add(10 * time.Second)
	for len(ps.ListPeers(topic)) == 0 {
		if time.Now().After(deadline) {
			t.Fatal("node never saw the remote's subscription")
		}
		time.Sleep(50 * time.Millisecond)
	}
	if _, err := ps.Subscribe(topic); err != nil {
		t.Fatal(err)
	}

	deadline = time.Now().Add(10 * time.Second)
	for offeredConnCount(node, offered) == 0 {
		if time.Now().After(deadline) {
			t.Fatal("node did not act on PX that answered its Join GRAFT")
		}
		time.Sleep(100 * time.Millisecond)
	}
}
