package pubsub

import (
	"context"
	"sync"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/libp2p/go-libp2p/core/host"

	pb "github.com/libp2p/go-libp2p-pubsub/pb"
)

// fakePeer is a peer that subscribes to a topic, records the RPCs that it gets, and otherwise does
// only what the test tells it to.
type fakePeer struct {
	host.Host
	topic string
	stop  context.CancelFunc

	mu       sync.Mutex
	write    func(*pb.RPC)
	received []*pb.RPC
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
		f.received = append(f.received, proto.Clone(rpc).(*pb.RPC))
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

func (f *fakePeer) request(mids ...string) {
	f.send(&pb.RPC{Control: &pb.ControlMessage{Iwant: []*pb.ControlIWant{{MessageIDs: mids}}}})
}

func (f *fakePeer) dontWant(mids ...string) {
	f.send(&pb.RPC{Control: &pb.ControlMessage{Idontwant: []*pb.ControlIDontWant{{MessageIDs: mids}}}})
}

func (f *fakePeer) push(data ...string) {
	rpc := &pb.RPC{}
	for _, d := range data {
		rpc.Publish = append(rpc.Publish, &pb.Message{Topic: &f.topic, Data: []byte(d)})
	}
	f.send(rpc)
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
