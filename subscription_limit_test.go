package pubsub

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	pb "github.com/libp2p/go-libp2p-pubsub/pb"

	"github.com/libp2p/go-libp2p/core/peer"
)

func subRPC(from peer.ID, subscribe bool, topics ...string) *RPC {
	opts := make([]*pb.RPC_SubOpts, len(topics))
	for i := range topics {
		opts[i] = &pb.RPC_SubOpts{Topicid: &topics[i], Subscribe: &subscribe}
	}
	return &RPC{RPC: pb.RPC{Subscriptions: opts}, from: from}
}

func peerTopicCount(ps *PubSub, pid peer.ID) int {
	n := 0
	for _, tmap := range ps.topics {
		if _, ok := tmap[pid]; ok {
			n++
		}
	}
	return n
}

// One small SUBSCRIBE per RPC must not grow p.topics past the per-peer cap.
func TestMaxSubscriptionsPerPeer(t *testing.T) {
	const limit = 5
	noisy, honest := peer.ID("noisy"), peer.ID("honest")
	ps := newLimitedPubSub(limit)

	for i := range 1000 {
		ps.handleIncomingRPC(subRPC(noisy, true, fmt.Sprintf("t%d", i)))
	}
	if got := peerTopicCount(ps, noisy); got != limit {
		t.Fatalf("noisy tracked in %d topics, want %d", got, limit)
	}
	if len(ps.topics) != limit {
		t.Fatalf("len(p.topics) = %d, want %d", len(ps.topics), limit)
	}

	// Re-subscribing to an already tracked topic at the cap is not a new membership.
	ps.handleIncomingRPC(subRPC(noisy, true, "t0"))
	if ps.peerSubCounts[noisy] != limit {
		t.Fatalf("count after re-subscribe = %d, want %d", ps.peerSubCounts[noisy], limit)
	}

	// The cap is per peer: another peer is unaffected.
	ps.handleIncomingRPC(subRPC(honest, true, "t999"))
	if peerTopicCount(ps, honest) != 1 {
		t.Fatal("honest peer's subscription was dropped")
	}

	// Unsubscribing frees a slot.
	ps.handleIncomingRPC(subRPC(noisy, false, "t0"))
	ps.handleIncomingRPC(subRPC(noisy, true, "fresh"))
	if _, ok := ps.topics["fresh"][noisy]; !ok {
		t.Fatal("subscription after unsubscribe was dropped")
	}
	if got := peerTopicCount(ps, noisy); got != ps.peerSubCounts[noisy] {
		t.Fatalf("peerSubCounts=%d disagrees with p.topics=%d", ps.peerSubCounts[noisy], got)
	}

	// Removing the peer clears both its memberships and its count.
	ps.clearPeerFromTopicsState(noisy)
	if _, ok := ps.peerSubCounts[noisy]; ok || peerTopicCount(ps, noisy) != 0 {
		t.Fatal("peer state not cleared on removal")
	}
}

func TestMaxTopicLength(t *testing.T) {
	pid := peer.ID("p")
	ps := newLimitedPubSub(0)
	ps.maxTopicLength = 8
	ps.handleIncomingRPC(subRPC(pid, true, "12345678", "123456789"))
	if _, ok := ps.topics["12345678"][pid]; !ok {
		t.Fatal("topic at the limit was dropped")
	}
	if _, ok := ps.topics["123456789"]; ok {
		t.Fatal("topic over the limit was tracked")
	}
	if ps.peerSubCounts[pid] != 1 {
		t.Fatalf("count = %d, want 1", ps.peerSubCounts[pid])
	}
}

func TestSubscriptionLimitDefaults(t *testing.T) {
	hosts := getDefaultHosts(t, 5)
	allow := NewAllowlistSubscriptionFilter("a")
	for _, tc := range []struct {
		name              string
		opts              []Option
		wantSubs, wantLen int
	}{
		{"no filter", nil, DefaultMaxSubscriptionsPerPeer, DefaultMaxTopicLength},
		{"filter set", []Option{WithSubscriptionFilter(allow)}, 0, 0},
		{"filter + explicit", []Option{WithSubscriptionFilter(allow), WithMaxSubscriptionsPerPeer(500), WithMaxTopicLength(256)}, 500, 256},
		{"explicit zero", []Option{WithMaxSubscriptionsPerPeer(0), WithMaxTopicLength(0)}, 0, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := hosts[0]
			hosts = hosts[1:]
			ps, err := NewFloodSub(context.Background(), h, tc.opts...)
			if err != nil {
				t.Fatal(err)
			}
			if ps.maxSubscriptionsPerPeer != tc.wantSubs || ps.maxTopicLength != tc.wantLen {
				t.Fatalf("limits = (%d, %d), want (%d, %d)", ps.maxSubscriptionsPerPeer, ps.maxTopicLength, tc.wantSubs, tc.wantLen)
			}
		})
	}
	for _, opt := range []Option{WithMaxSubscriptionsPerPeer(-1), WithMaxTopicLength(-1)} {
		if _, err := NewFloodSub(context.Background(), hosts[0], opt); err == nil {
			t.Fatal("negative limit accepted")
		}
	}
}

func subOpt(topic string, subscribe bool) *pb.RPC_SubOpts {
	return &pb.RPC_SubOpts{Topicid: &topic, Subscribe: &subscribe}
}

func newLimitedPubSub(limit int) *PubSub {
	return &PubSub{
		rt:                      &FloodSubRouter{},
		logger:                  slog.New(slog.DiscardHandler),
		topics:                  make(map[string]map[peer.ID]peerTopicState),
		peerSubCounts:           make(map[peer.ID]int),
		myTopics:                make(map[string]*Topic),
		maxSubscriptionsPerPeer: limit,
	}
}

func peerTopics(ps *PubSub, pid peer.ID) []string {
	var topics []string
	for t, tmap := range ps.topics {
		if _, ok := tmap[pid]; ok {
			topics = append(topics, t)
		}
	}
	slices.Sort(topics)
	return topics
}

// A peer at the limit can replace a topic in one RPC, wherever the unsubscribe
// is in it, and only the last entry for a topic counts.
func TestSubscriptionChangesWithinOneRPC(t *testing.T) {
	pid := peer.ID("p")
	ps := newLimitedPubSub(2)
	ps.handleIncomingRPC(subRPC(pid, true, "a", "b"))

	ps.handleIncomingRPC(&RPC{from: pid, RPC: pb.RPC{Subscriptions: []*pb.RPC_SubOpts{subOpt("c", true), subOpt("a", false)}}})
	if got := peerTopics(ps, pid); !slices.Equal(got, []string{"b", "c"}) {
		t.Fatalf("after replacing a with c: %v", got)
	}

	// Subscribing and unsubscribing again in one RPC changes nothing.
	ps.handleIncomingRPC(&RPC{from: pid, RPC: pb.RPC{Subscriptions: []*pb.RPC_SubOpts{subOpt("d", true), subOpt("d", false)}}})
	// Unsubscribing and subscribing again keeps the topic.
	ps.handleIncomingRPC(&RPC{from: pid, RPC: pb.RPC{Subscriptions: []*pb.RPC_SubOpts{subOpt("b", false), subOpt("b", true)}}})
	if got := peerTopics(ps, pid); !slices.Equal(got, []string{"b", "c"}) || ps.peerSubCounts[pid] != 2 {
		t.Fatalf("topics %v, count %d; want [b c], 2", got, ps.peerSubCounts[pid])
	}

	// More new topics than there is room for: the first ones are kept.
	ps.handleIncomingRPC(&RPC{from: pid, RPC: pb.RPC{Subscriptions: []*pb.RPC_SubOpts{
		subOpt("x", true), subOpt("b", false), subOpt("y", true), subOpt("c", false), subOpt("z", true),
	}}})
	if got := peerTopics(ps, pid); !slices.Equal(got, []string{"x", "y"}) {
		t.Fatalf("after replacing both topics: %v", got)
	}

	// A topic keeps the place of its first mention: with room for one, m is
	// kept although its last entry comes after n.
	ps.handleIncomingRPC(&RPC{from: pid, RPC: pb.RPC{Subscriptions: []*pb.RPC_SubOpts{
		subOpt("x", false), subOpt("m", true), subOpt("n", true), subOpt("m", true),
	}}})
	if got := peerTopics(ps, pid); !slices.Equal(got, []string{"m", "y"}) {
		t.Fatalf("after one topic made room: %v", got)
	}
}

// Messages in an RPC are still processed when its subscriptions are ignored.
func TestMessagesProcessedWhenSubscriptionsIgnored(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	hosts := getDefaultHosts(t, 2)
	ps := getPubsub(ctx, hosts[0], WithMaxSubscriptionsPerPeer(1), WithMessageSignaturePolicy(StrictNoSign))
	sub, err := ps.Subscribe("news")
	if err != nil {
		t.Fatal(err)
	}
	from := hosts[1].ID()
	topic := "news"
	done := make(chan []string)
	ps.eval <- func() {
		ps.handleIncomingRPC(&RPC{from: from, RPC: pb.RPC{
			Subscriptions: []*pb.RPC_SubOpts{subOpt("a", true), subOpt("b", true)},
			Publish:       []*pb.Message{{Topic: &topic, Data: []byte("hello")}},
		}})
		done <- peerTopics(ps, from)
	}
	if got := <-done; !slices.Equal(got, []string{"a"}) {
		t.Fatalf("tracked %v, want [a]", got)
	}
	msg, err := sub.Next(ctx)
	if err != nil {
		t.Fatalf("message in an RPC with an ignored subscription was not delivered: %v", err)
	}
	if string(msg.Data) != "hello" {
		t.Fatalf("got %q", msg.Data)
	}
}

// A subscription to a topic the peer already has is applied at the limit, and
// the count entry goes away with the last topic.
func TestSubscriptionLimitBookkeeping(t *testing.T) {
	pid := peer.ID("p")
	ps := newLimitedPubSub(1)
	ps.handleIncomingRPC(subRPC(pid, true, "a"))

	topic, yes := "a", true
	ps.handleIncomingRPC(&RPC{from: pid, RPC: pb.RPC{Subscriptions: []*pb.RPC_SubOpts{{Topicid: &topic, Subscribe: &yes, RequestsPartial: &yes}}}})
	if !ps.topics["a"][pid].requestsPartial {
		t.Fatal("re-subscription at the limit was ignored")
	}

	ps.handleIncomingRPC(subRPC(pid, false, "a"))
	if _, ok := ps.peerSubCounts[pid]; ok {
		t.Fatal("count entry kept for a peer without topics")
	}
}

type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// The limits hold between two hosts, and ignored subscriptions and a local
// topic over the length limit are logged.
func TestSubscriptionLimitsBetweenHosts(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	hosts := getDefaultHosts(t, 2)
	var logs lockedBuffer
	a := getPubsub(ctx, hosts[0])
	b := getPubsub(ctx, hosts[1], WithMaxSubscriptionsPerPeer(5), WithMaxTopicLength(16),
		WithLogger(slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))))
	aID := hosts[0].ID()

	subscribe := func(topic string) *Subscription {
		t.Helper()
		sub, err := a.Subscribe(topic)
		if err != nil {
			t.Fatal(err)
		}
		return sub
	}
	// What b tracks for a, read on b's event loop.
	tracked := func() (topics []string, count int, hasCount bool) {
		done := make(chan struct{})
		b.eval <- func() {
			topics = peerTopics(b, aID)
			count, hasCount = b.peerSubCounts[aID]
			close(done)
		}
		<-done
		return
	}
	waitFor := func(what string, cond func(topics []string) bool) []string {
		t.Helper()
		deadline := time.Now().Add(10 * time.Second)
		for {
			topics, count, _ := tracked()
			if count != len(topics) {
				t.Fatalf("count %d disagrees with topics %v", count, topics)
			}
			if cond(topics) {
				return topics
			}
			if time.Now().After(deadline) {
				t.Fatalf("timed out waiting for %s; tracked %v", what, topics)
			}
			time.Sleep(10 * time.Millisecond)
		}
	}

	// a announces all of these in one RPC when the stream opens.
	subs := make(map[string]*Subscription)
	for i := range 20 {
		topic := fmt.Sprintf("topic-%02d", i)
		subs[topic] = subscribe(topic)
	}
	tooLong := strings.Repeat("x", 17)
	subscribe(tooLong)
	connect(t, hosts[0], hosts[1])
	kept := waitFor("5 topics", func(topics []string) bool { return len(topics) == 5 })

	// Later RPCs don't get past the limit either. The unsubscribe that follows
	// shows that b has processed them.
	subscribe("late")
	subs[kept[0]].Cancel()
	left := waitFor("4 topics", func(topics []string) bool { return len(topics) == 4 })
	if slices.Contains(left, "late") || slices.Contains(left, tooLong) || slices.Contains(left, kept[0]) {
		t.Fatalf("tracked %v", left)
	}

	// The unsubscribe made room for one new topic.
	subscribe("fresh")
	waitFor("the new topic", func(topics []string) bool { return len(topics) == 5 && slices.Contains(topics, "fresh") })

	if out := logs.String(); !strings.Contains(out, "ignored subscriptions from peer") {
		t.Fatalf("ignored subscriptions were not logged:\n%s", out)
	}

	// b warns when it joins a topic that it would ignore from a remote peer.
	if strings.Contains(logs.String(), "longer than the topic length limit") {
		t.Fatal("warning logged before joining")
	}
	if _, err := b.Join("short"); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(logs.String(), "longer than the topic length limit") {
		t.Fatal("warning logged for a topic within the limit")
	}
	if _, err := b.Join(tooLong); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(logs.String(), "longer than the topic length limit") {
		t.Fatal("no warning for a local topic over the length limit")
	}

	// Everything is released when the peer goes away.
	hosts[0].Close()
	waitFor("no topics", func(topics []string) bool { return len(topics) == 0 })
	if _, _, hasCount := tracked(); hasCount {
		t.Fatal("count entry kept for a disconnected peer")
	}
}
