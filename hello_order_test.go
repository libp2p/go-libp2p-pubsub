package pubsub

import (
	"context"
	"fmt"
	"log/slog"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/libp2p/go-libp2p-pubsub/partialmessages"
	pb "github.com/libp2p/go-libp2p-pubsub/pb"

	"github.com/libp2p/go-libp2p/core/peer"
)

// helloTopics returns the topics of ps's hello packet in order, read on the event loop.
func helloTopics(ps *PubSub) []*pb.RPC_SubOpts {
	var subs []*pb.RPC_SubOpts
	done := make(chan struct{})
	ps.eval <- func() {
		subs = ps.getHelloPacket().GetSubscriptions()
		close(done)
	}
	<-done
	return subs
}

func helloTopicNames(ps *PubSub) []string {
	var names []string
	for _, s := range helloTopics(ps) {
		names = append(names, s.GetTopicid())
	}
	return names
}

func mustJoin(t *testing.T, ps *PubSub, topic string, opts ...TopicOpt) *Topic {
	t.Helper()
	tp, err := ps.Join(topic, opts...)
	if err != nil {
		t.Fatal(err)
	}
	return tp
}

func subscribeTopic(t *testing.T, tp *Topic) *Subscription {
	t.Helper()
	sub, err := tp.Subscribe()
	if err != nil {
		t.Fatal(err)
	}
	return sub
}

// The hello packet lists topics in the order this node joined them.
func TestHelloPacketJoinOrder(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ps := getPubsub(ctx, getDefaultHosts(t, 1)[0])

	if got := helloTopicNames(ps); len(got) != 0 {
		t.Fatalf("no topics joined, hello has %v", got)
	}

	// Join order differs from name order, and subscribe order differs from join order.
	c := mustJoin(t, ps, "c")
	a := mustJoin(t, ps, "a")
	b := mustJoin(t, ps, "b")
	subscribeTopic(t, b)
	subscribeTopic(t, a)
	subscribeTopic(t, c)
	if got, want := helloTopicNames(ps), []string{"c", "a", "b"}; !slices.Equal(got, want) {
		t.Fatalf("hello %v, want %v", got, want)
	}

	// Joined but not subscribed: not announced.
	mustJoin(t, ps, "joined-only")
	// Relayed only: announced in join order.
	r := mustJoin(t, ps, "relay")
	if _, err := r.Relay(); err != nil {
		t.Fatal(err)
	}
	// Fanout-only: never announced, even when subscribed.
	subscribeTopic(t, mustJoin(t, ps, "fanout", FanoutOnly()))
	// The deprecated PubSub.Subscribe joins too.
	if _, err := ps.Subscribe("legacy"); err != nil {
		t.Fatal(err)
	}
	if got, want := helloTopicNames(ps), []string{"c", "a", "b", "relay", "legacy"}; !slices.Equal(got, want) {
		t.Fatalf("hello %v, want %v", got, want)
	}

}

// Leaving a topic and joining it again counts as a new join.
func TestHelloPacketRejoinMovesToEnd(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ps := getPubsub(ctx, getDefaultHosts(t, 1)[0])

	first := mustJoin(t, ps, "first")
	sub := subscribeTopic(t, first)
	subscribeTopic(t, mustJoin(t, ps, "second"))
	if got, want := helloTopicNames(ps), []string{"first", "second"}; !slices.Equal(got, want) {
		t.Fatalf("hello %v, want %v", got, want)
	}

	sub.Cancel()
	// Cancel is processed on the event loop; Close fails until it is.
	deadline := time.Now().Add(5 * time.Second)
	for err := first.Close(); err != nil; err = first.Close() {
		if time.Now().After(deadline) {
			t.Fatal(err)
		}
		time.Sleep(10 * time.Millisecond)
	}
	subscribeTopic(t, mustJoin(t, ps, "first"))
	if got, want := helloTopicNames(ps), []string{"second", "first"}; !slices.Equal(got, want) {
		t.Fatalf("hello %v, want %v", got, want)
	}
}

// Topic options carried in the hello packet stay with their topic after sorting.
func TestHelloPacketKeepsTopicOptions(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ext := &partialmessages.PartialMessagesExtension[peerState]{
		Logger:        slog.Default(),
		OnEmitGossip:  func(string, []byte, []peer.ID, map[peer.ID]peerState) {},
		OnIncomingRPC: func(peer.ID, map[peer.ID]peerState, *pb.PartialMessagesExtension) error { return nil },
	}
	ps := getGossipsub(ctx, getDefaultHosts(t, 1)[0], WithPartialMessagesExtension(ext))

	subscribeTopic(t, mustJoin(t, ps, "z-supports", SupportsPartialMessages()))
	subscribeTopic(t, mustJoin(t, ps, "y-plain"))
	subscribeTopic(t, mustJoin(t, ps, "x-requests", RequestPartialMessages()))

	got := helloTopics(ps)
	want := []struct {
		topic              string
		requests, supports bool
	}{
		{"z-supports", false, true},
		{"y-plain", false, false},
		{"x-requests", true, true},
	}
	if len(got) != len(want) {
		t.Fatalf("hello has %d topics, want %d", len(got), len(want))
	}
	for i, w := range want {
		g := got[i]
		if g.GetTopicid() != w.topic || g.GetRequestsPartial() != w.requests || g.GetSupportsSendingPartial() != w.supports || !g.GetSubscribe() {
			t.Fatalf("entry %d = %v, want %+v", i, g, w)
		}
	}
}

// Topics joined from many goroutines at once each get their own place, and the
// hello packet follows the order the event loop accepted them in.
func TestHelloPacketConcurrentJoins(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ps := getPubsub(ctx, getDefaultHosts(t, 1)[0])

	const n = 64
	var wg sync.WaitGroup
	for i := range n {
		wg.Add(1)
		go func() {
			defer wg.Done()
			subscribeTopic(t, mustJoin(t, ps, fmt.Sprintf("t%02d", i)))
		}()
	}
	wg.Wait()

	got := helloTopicNames(ps)
	if len(got) != n {
		t.Fatalf("hello has %d topics, want %d", len(got), n)
	}
	var seqs []uint64
	done := make(chan struct{})
	ps.eval <- func() {
		for _, topic := range got {
			seqs = append(seqs, ps.myTopics[topic].joinSeq)
		}
		close(done)
	}
	<-done
	for i := 1; i < len(seqs); i++ {
		if seqs[i] <= seqs[i-1] {
			t.Fatalf("join numbers not increasing at %d: %v", i, seqs)
		}
	}
}
