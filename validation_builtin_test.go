package pubsub

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"log/slog"
	"math/rand"
	"sync"
	"testing"
	"time"

	pool "github.com/libp2p/go-buffer-pool"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-msgio"
	"github.com/multiformats/go-varint"
	"google.golang.org/protobuf/proto"

	pb "github.com/libp2p/go-libp2p-pubsub/pb"
)

var rng *concurrentRNG

type concurrentRNG struct {
	mu  sync.Mutex
	rng *rand.Rand
}

func (r *concurrentRNG) Intn(n int) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.rng.Intn(n)
}

func init() {
	rng = &concurrentRNG{
		rng: rand.New(rand.NewSource(314159)),
	}
}

func TestBasicSeqnoValidator1(t *testing.T) {
	synctestTest(t, func(t *testing.T) {
		testBasicSeqnoValidator(t, time.Minute)
	})
}

func TestBasicSeqnoValidator2(t *testing.T) {
	synctestTest(t, func(t *testing.T) {
		testBasicSeqnoValidator(t, time.Nanosecond)
	})
}

func testBasicSeqnoValidator(t *testing.T, ttl time.Duration) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	hosts := getDefaultHosts(t, 20)
	psubs := getPubsubsWithOptionC(ctx, hosts,
		func(i int) Option {
			return WithDefaultValidator(NewBasicSeqnoValidator(newMockPeerMetadataStore(), slog.Default()))
		},
		func(i int) Option {
			return WithSeenMessagesTTL(ttl)
		},
	)

	var msgs []*Subscription
	for _, ps := range psubs {
		subch, err := ps.Subscribe("foobar")
		if err != nil {
			t.Fatal(err)
		}

		msgs = append(msgs, subch)
	}

	// connectAll(t, hosts)
	sparseConnect(t, hosts)

	time.Sleep(time.Millisecond * 100)

	for i := range 100 {
		msg := fmt.Appendf(nil, "%d the flooooooood %d", i, i)

		owner := rng.Intn(len(psubs))

		psubs[owner].Publish("foobar", msg)

		for _, sub := range msgs {
			got, err := sub.Next(ctx)
			if err != nil {
				t.Fatal(sub.err)
			}
			if !bytes.Equal(msg, got.Data) {
				t.Fatal("got wrong message!")
			}
		}
	}
}

func TestBasicSeqnoValidatorReplay(t *testing.T) {
	synctestTest(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		hosts := getDefaultHosts(t, 20)
		psubs := getPubsubsWithOptionC(ctx, hosts[:19],
			func(i int) Option {
				return WithDefaultValidator(NewBasicSeqnoValidator(newMockPeerMetadataStore(), slog.Default()))
			},
			func(i int) Option {
				return WithSeenMessagesTTL(time.Nanosecond)
			},
		)
		_ = newReplayActor(t, ctx, hosts[19])

		var msgs []*Subscription
		for _, ps := range psubs {
			subch, err := ps.Subscribe("foobar")
			if err != nil {
				t.Fatal(err)
			}

			msgs = append(msgs, subch)
		}

		sparseConnect(t, hosts)

		time.Sleep(time.Millisecond * 100)

		for i := range 10 {
			msg := fmt.Appendf(nil, "%d the flooooooood %d", i, i)

			owner := rng.Intn(len(psubs))

			psubs[owner].Publish("foobar", msg)

			for _, sub := range msgs {
				got, err := sub.Next(ctx)
				if err != nil {
					t.Fatal(sub.err)
				}
				if !bytes.Equal(msg, got.Data) {
					t.Fatal("got wrong message!")
				}
			}
		}

		for _, sub := range msgs {
			assertNeverReceives(t, sub, time.Second)
		}
	})
}

type scriptedPeerMetadataStore struct {
	responses [][]byte
	gets      int
	puts      int
	lastPut   []byte
}

func (s *scriptedPeerMetadataStore) Get(_ context.Context, _ peer.ID) ([]byte, error) {
	idx := s.gets
	s.gets++
	if idx < len(s.responses) {
		return s.responses[idx], nil
	}
	if s.lastPut != nil {
		return s.lastPut, nil
	}
	return nil, nil
}

func (s *scriptedPeerMetadataStore) Put(_ context.Context, _ peer.ID, v []byte) error {
	s.puts++
	s.lastPut = append([]byte(nil), v...)
	return nil
}

func TestBasicSeqnoValidatorWidths(t *testing.T) {
	ctx := context.Background()
	author := peer.ID("author-peer")
	encodeUint64 := func(v uint64) []byte {
		b := make([]byte, 8)
		binary.BigEndian.PutUint64(b, v)
		return b
	}
	makeMsg := func(seqno []byte) *Message {
		return &Message{
			Message: &pb.Message{
				From:  []byte(author),
				Seqno: seqno,
			},
		}
	}

	t.Run("invalid message seqno lengths are ignored without store access", func(t *testing.T) {
		invalid := [][]byte{
			nil,
			{},
			{1},
			{1, 2, 3, 4},
			{1, 2, 3, 4, 5, 6, 7},
			{0, 0, 0, 0, 0, 0, 0, 1, 9},
			bytes.Repeat([]byte{1}, 16),
		}
		for _, seqno := range invalid {
			store := &scriptedPeerMetadataStore{}
			val := NewBasicSeqnoValidator(store, slog.Default())
			if res := val(ctx, author, makeMsg(seqno)); res != ValidationIgnore {
				t.Fatalf("seqno len %d: expected ValidationIgnore, got %v", len(seqno), res)
			}
			if store.gets != 0 || store.puts != 0 {
				t.Fatalf("seqno len %d: expected no store access, got gets=%d puts=%d", len(seqno), store.gets, store.puts)
			}
		}
	})

	t.Run("invalid stored nonce lengths on first read are ignored without write", func(t *testing.T) {
		invalidStored := [][]byte{
			{1},
			{1, 2, 3, 4, 5, 6, 7},
			{0, 0, 0, 0, 0, 0, 0, 1, 2},
			bytes.Repeat([]byte{1}, 16),
		}
		for _, stored := range invalidStored {
			store := &scriptedPeerMetadataStore{responses: [][]byte{stored}}
			val := NewBasicSeqnoValidator(store, slog.Default())
			if res := val(ctx, author, makeMsg(encodeUint64(10))); res != ValidationIgnore {
				t.Fatalf("stored len %d: expected ValidationIgnore, got %v", len(stored), res)
			}
			if store.gets != 1 || store.puts != 0 {
				t.Fatalf("stored len %d: expected gets=1 puts=0, got gets=%d puts=%d", len(stored), store.gets, store.puts)
			}
		}
	})

	t.Run("invalid stored nonce lengths on second read under lock are ignored without write", func(t *testing.T) {
		invalidStored := [][]byte{
			{1},
			{1, 2, 3, 4, 5, 6, 7},
			{0, 0, 0, 0, 0, 0, 0, 1, 2},
			bytes.Repeat([]byte{1}, 16),
		}
		for _, stored := range invalidStored {
			// First Get returns empty (absent), second Get under exclusive lock returns malformed nonce.
			store := &scriptedPeerMetadataStore{responses: [][]byte{nil, stored}}
			val := NewBasicSeqnoValidator(store, slog.Default())
			if res := val(ctx, author, makeMsg(encodeUint64(10))); res != ValidationIgnore {
				t.Fatalf("second-read stored len %d: expected ValidationIgnore, got %v", len(stored), res)
			}
			if store.gets != 2 || store.puts != 0 {
				t.Fatalf("second-read stored len %d: expected gets=2 puts=0, got gets=%d puts=%d", len(stored), store.gets, store.puts)
			}
		}
	})

	t.Run("normal acceptance, advancement, zero seqno, and replay suppression", func(t *testing.T) {
		store := &scriptedPeerMetadataStore{}
		val := NewBasicSeqnoValidator(store, slog.Default())

		// Zero 8-byte seqno is ignored (not greater than initial nonce 0).
		if res := val(ctx, author, makeMsg(encodeUint64(0))); res != ValidationIgnore {
			t.Fatalf("seqno 0: expected ValidationIgnore, got %v", res)
		}
		if store.puts != 0 {
			t.Fatalf("seqno 0: expected 0 puts, got %d", store.puts)
		}

		// Valid seqno 5 advances stored nonce.
		if res := val(ctx, author, makeMsg(encodeUint64(5))); res != ValidationAccept {
			t.Fatalf("seqno 5: expected ValidationAccept, got %v", res)
		}
		if store.puts != 1 || !bytes.Equal(store.lastPut, encodeUint64(5)) {
			t.Fatalf("seqno 5: unexpected store state puts=%d lastPut=%x", store.puts, store.lastPut)
		}

		// Replay of equal and lower seqnos is ignored without writes.
		for _, replay := range []uint64{5, 4, 1} {
			if res := val(ctx, author, makeMsg(encodeUint64(replay))); res != ValidationIgnore {
				t.Fatalf("replay seqno %d: expected ValidationIgnore, got %v", replay, res)
			}
		}
		if store.puts != 1 {
			t.Fatalf("replays should not write: puts=%d", store.puts)
		}

		// Higher seqno 6 is accepted and stored.
		if res := val(ctx, author, makeMsg(encodeUint64(6))); res != ValidationAccept {
			t.Fatalf("seqno 6: expected ValidationAccept, got %v", res)
		}
		if store.puts != 2 || !bytes.Equal(store.lastPut, encodeUint64(6)) {
			t.Fatalf("seqno 6: unexpected store state puts=%d lastPut=%x", store.puts, store.lastPut)
		}
	})
}

type mockPeerMetadataStore struct {
	meta map[peer.ID][]byte
}

func newMockPeerMetadataStore() *mockPeerMetadataStore {
	return &mockPeerMetadataStore{
		meta: make(map[peer.ID][]byte),
	}
}

func (m *mockPeerMetadataStore) Get(ctx context.Context, p peer.ID) ([]byte, error) {
	v, ok := m.meta[p]
	if !ok {
		return nil, nil
	}
	return v, nil
}

func (m *mockPeerMetadataStore) Put(ctx context.Context, p peer.ID, v []byte) error {
	m.meta[p] = v
	return nil
}

// chanMutex is a channel-based mutual exclusion lock that is compatible with
// testing/synctest. Unlike sync.Mutex, a goroutine blocked while acquiring it is
// durably blocked, so the synctest fake clock can keep advancing while another
// goroutine holds the lock across a clock-driven blocking call (e.g. a stream
// write). With sync.Mutex the contended acquire is not a durable block, which
// freezes the bubble's clock and can deadlock the test.
type chanMutex chan struct{}

func newChanMutex() chanMutex { return make(chanMutex, 1) }

func (m chanMutex) Lock()   { m <- struct{}{} }
func (m chanMutex) Unlock() { <-m }

type replayActor struct {
	t *testing.T

	ctx context.Context
	h   host.Host

	mx  chanMutex
	out map[peer.ID]network.Stream
}

func newReplayActor(t *testing.T, ctx context.Context, h host.Host) *replayActor {
	replay := &replayActor{t: t, ctx: ctx, h: h, mx: newChanMutex(), out: make(map[peer.ID]network.Stream)}
	h.SetStreamHandler(FloodSubID, replay.handleStream)
	h.Network().Notify(&network.NotifyBundle{ConnectedF: replay.connected})
	return replay
}

func (r *replayActor) handleStream(s network.Stream) {
	defer s.Close()

	p := s.Conn().RemotePeer()

	rd := msgio.NewVarintReaderSize(s, 65536)
	for {
		msgbytes, err := rd.ReadMsg()
		if err != nil {
			s.Reset()
			rd.ReleaseMsg(msgbytes)
			return
		}

		rpc := new(pb.RPC)
		err = proto.Unmarshal(msgbytes, rpc)
		rd.ReleaseMsg(msgbytes)
		if err != nil {
			s.Reset()
			return
		}

		// subscribe to the same topics as our peer
		subs := rpc.GetSubscriptions()
		if len(subs) != 0 {
			go r.send(p, &pb.RPC{Subscriptions: subs})
		}

		// replay all received messages
		for _, pmsg := range rpc.GetPublish() {
			go r.replay(pmsg)
		}
	}
}

func (r *replayActor) send(p peer.ID, rpc *pb.RPC) {
	r.mx.Lock()
	defer r.mx.Unlock()

	s, ok := r.out[p]
	if !ok {
		r.t.Logf("cannot send message to %s: no stream", p)
		return
	}

	size := uint64(proto.Size(rpc))

	buf := pool.Get(varint.UvarintSize(size) + int(size))
	defer pool.Put(buf)

	n := binary.PutUvarint(buf, size)

	out, err := proto.MarshalOptions{}.MarshalAppend(buf[:n], rpc)
	if err != nil {
		r.t.Logf("replay: error marshalling message: %s", err)
		return
	}

	_, err = s.Write(out)
	if err != nil {
		r.t.Logf("replay: error sending message: %s", err)
	}
}

func (r *replayActor) replay(msg *pb.Message) {
	// replay the message 10 times to a random subset of peers
	for range 10 {
		delay := time.Duration(1+rng.Intn(20)) * time.Millisecond
		time.Sleep(delay)

		var peers []peer.ID
		r.mx.Lock()
		for p := range r.out {
			if rng.Intn(2) > 0 {
				peers = append(peers, p)
			}
		}
		r.mx.Unlock()

		rpc := &pb.RPC{Publish: []*pb.Message{msg}}
		r.t.Logf("replaying msg to %d peers", len(peers))
		for _, p := range peers {
			r.send(p, rpc)
		}
	}
}

func (r *replayActor) handleConnected(p peer.ID) {
	s, err := r.h.NewStream(r.ctx, p, FloodSubID)
	if err != nil {
		r.t.Logf("replay: error opening stream: %s", err)
		return
	}

	r.mx.Lock()
	defer r.mx.Unlock()
	r.out[p] = s
}

func (r *replayActor) connected(_ network.Network, conn network.Conn) {
	go r.handleConnected(conn.RemotePeer())
}
