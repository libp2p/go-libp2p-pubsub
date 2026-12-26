package pubsub

import (
	"bytes"
	"context"
	"fmt"
	"math/rand"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/libp2p/go-libp2p/core/discovery"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/peer"
)

type mockDiscoveryServer struct {
	mx sync.Mutex
	db map[string]map[peer.ID]*discoveryRegistration
}

type discoveryRegistration struct {
	info peer.AddrInfo
	ttl  time.Duration
}

func newDiscoveryServer() *mockDiscoveryServer {
	return &mockDiscoveryServer{
		db: make(map[string]map[peer.ID]*discoveryRegistration),
	}
}

func (s *mockDiscoveryServer) Advertise(ns string, info peer.AddrInfo, ttl time.Duration) (time.Duration, error) {
	s.mx.Lock()
	defer s.mx.Unlock()

	peers, ok := s.db[ns]
	if !ok {
		peers = make(map[peer.ID]*discoveryRegistration)
		s.db[ns] = peers
	}
	peers[info.ID] = &discoveryRegistration{info, ttl}
	return ttl, nil
}

func (s *mockDiscoveryServer) FindPeers(ns string, limit int) (<-chan peer.AddrInfo, error) {
	s.mx.Lock()
	defer s.mx.Unlock()

	peers, ok := s.db[ns]
	if !ok || len(peers) == 0 {
		emptyCh := make(chan peer.AddrInfo)
		close(emptyCh)
		return emptyCh, nil
	}

	count := min(len(peers), limit)
	ch := make(chan peer.AddrInfo, count)
	numSent := 0
	for _, reg := range peers {
		if numSent == count {
			break
		}
		numSent++
		ch <- reg.info
	}
	close(ch)

	return ch, nil
}

func (s *mockDiscoveryServer) hasPeerRecord(ns string, pid peer.ID) bool {
	s.mx.Lock()
	defer s.mx.Unlock()

	if peers, ok := s.db[ns]; ok {
		_, ok := peers[pid]
		return ok
	}
	return false
}

type mockDiscoveryClient struct {
	host   host.Host
	server *mockDiscoveryServer
}

func (d *mockDiscoveryClient) Advertise(ctx context.Context, ns string, opts ...discovery.Option) (time.Duration, error) {
	var options discovery.Options
	err := options.Apply(opts...)
	if err != nil {
		return 0, err
	}

	return d.server.Advertise(ns, *host.InfoFromHost(d.host), options.Ttl)
}

func (d *mockDiscoveryClient) FindPeers(ctx context.Context, ns string, opts ...discovery.Option) (<-chan peer.AddrInfo, error) {
	var options discovery.Options
	err := options.Apply(opts...)
	if err != nil {
		return nil, err
	}

	return d.server.FindPeers(ns, options.Limit)
}

type dummyDiscovery struct{}

func (d *dummyDiscovery) Advertise(ctx context.Context, ns string, opts ...discovery.Option) (time.Duration, error) {
	return time.Hour, nil
}

func (d *dummyDiscovery) FindPeers(ctx context.Context, ns string, opts ...discovery.Option) (<-chan peer.AddrInfo, error) {
	retCh := make(chan peer.AddrInfo)
	go func() {
		select {
		case <-time.After(time.Second):
		case <-ctx.Done():
		}
		close(retCh)
	}()
	return retCh, nil
}

type countingDiscovery struct {
	dummyDiscovery
	calls atomic.Int64
}

func (d *countingDiscovery) FindPeers(context.Context, string, ...discovery.Option) (<-chan peer.AddrInfo, error) {
	d.calls.Add(1)
	ch := make(chan peer.AddrInfo)
	close(ch)
	return ch, nil
}

func TestDiscoveryPollInterval(t *testing.T) {
	synctestTest(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		hosts := getDefaultHosts(t, 2)
		regular, slow := new(countingDiscovery), new(countingDiscovery)
		a := getPubsub(ctx, hosts[0], WithDiscovery(regular))
		b := getPubsub(ctx, hosts[1], WithDiscovery(slow, WithDiscoveryPollInterval(5*DiscoveryPollInterval)))
		synctest.Wait() // let the initial polls finish before subscribing
		for _, ps := range []*PubSub{a, b} {
			topic, err := ps.Join("sparse")
			if err != nil {
				t.Fatal(err)
			}
			if _, err := topic.Subscribe(); err != nil {
				t.Fatal(err)
			}
		}
		// Both subscriptions discover immediately, then follow independent timers.
		for tick := 0; tick <= 5; tick++ {
			if tick > 0 {
				time.Sleep(DiscoveryPollInterval)
			}
			synctest.Wait()
			if got := regular.calls.Load(); got != int64(1+tick) {
				t.Fatalf("tick %d: default discovery called %d times", tick, got)
			}
			if got := slow.calls.Load(); got != int64(1+tick/5) {
				t.Fatalf("tick %d: slow discovery called %d times", tick, got)
			}
		}
	})
}

func TestDiscoveryReadinessBeforeNextPoll(t *testing.T) {
	synctestTest(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		hosts := getDefaultHosts(t, 2)
		server := newDiscoveryServer()
		client := &mockDiscoveryClient{host: hosts[0], server: server}
		sender := getPubsub(ctx, hosts[0], WithDiscovery(client,
			WithDiscoveryOpts(discovery.Limit(1)), WithDiscoveryPollInterval(time.Minute)))
		receiver := getPubsub(ctx, hosts[1])
		synctest.Wait() // no more background polls for a minute

		out, err := sender.Join("late")
		if err != nil {
			t.Fatal(err)
		}
		in, err := receiver.Join("late")
		if err != nil {
			t.Fatal(err)
		}
		sub, err := in.Subscribe()
		if err != nil {
			t.Fatal(err)
		}
		if _, err := server.Advertise("floodsub:late", *host.InfoFromHost(hosts[1]), time.Minute); err != nil {
			t.Fatal(err)
		}

		deadline, stop := context.WithTimeout(ctx, time.Second)
		defer stop()
		if err := out.Publish(deadline, []byte("hello"), WithReadiness(MinTopicSize(1))); err != nil {
			t.Fatal(err)
		}
		if _, err := sub.Next(deadline); err != nil {
			t.Fatal(err)
		}
	})
}

func TestInvalidDiscoveryPollInterval(t *testing.T) {
	for _, interval := range []time.Duration{0, -time.Second} {
		opt := WithDiscovery(&dummyDiscovery{}, WithDiscoveryPollInterval(interval))
		if err := opt(&PubSub{disc: &discover{}}); err == nil {
			t.Fatalf("accepted poll interval %s", interval)
		}
	}
}

func TestSimpleDiscovery(t *testing.T) {
	synctestTest(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		// Setup Discovery server and pubsub clients
		const numHosts = 20
		const topic = "foobar"

		server := newDiscoveryServer()
		discOpts := []discovery.Option{discovery.Limit(numHosts), discovery.TTL(1 * time.Minute)}

		hosts := getDefaultHosts(t, numHosts)
		psubs := make([]*PubSub, numHosts)
		topicHandlers := make([]*Topic, numHosts)

		for i, h := range hosts {
			disc := &mockDiscoveryClient{h, server}
			ps := getPubsub(ctx, h, WithDiscovery(disc, WithDiscoveryOpts(discOpts...)))
			psubs[i] = ps
			topicHandlers[i], _ = ps.Join(topic)
		}

		// Subscribe with all but one pubsub instance
		msgs := make([]*Subscription, numHosts)
		for i, th := range topicHandlers[1:] {
			subch, err := th.Subscribe()
			if err != nil {
				t.Fatal(err)
			}

			msgs[i+1] = subch
		}

		// Wait for the advertisements to go through then check that they did
		for {
			server.mx.Lock()
			numPeers := len(server.db["floodsub:foobar"])
			server.mx.Unlock()
			if numPeers == numHosts-1 {
				break
			} else {
				time.Sleep(time.Millisecond * 100)
			}
		}

		for i, h := range hosts[1:] {
			if !server.hasPeerRecord("floodsub:"+topic, h.ID()) {
				t.Fatalf("Server did not register host %d with ID: %s", i+1, h.ID())
			}
		}

		// Try subscribing followed by publishing a single message
		subch, err := topicHandlers[0].Subscribe()
		if err != nil {
			t.Fatal(err)
		}
		msgs[0] = subch

		msg := []byte("first message")
		if err := topicHandlers[0].Publish(ctx, msg, WithReadiness(MinTopicSize(numHosts-1))); err != nil {
			t.Fatal(err)
		}

		for _, sub := range msgs {
			got, err := sub.Next(ctx)
			if err != nil {
				t.Fatal(sub.err)
			}
			if !bytes.Equal(msg, got.Data) {
				t.Fatal("got wrong message!")
			}
		}

		// Try random peers sending messages and make sure they are received
		for i := range 100 {
			msg := fmt.Appendf(nil, "%d the flooooooood %d", i, i)

			owner := rand.Intn(len(psubs))

			if err := topicHandlers[owner].Publish(ctx, msg, WithReadiness(MinTopicSize(1))); err != nil {
				t.Fatal(err)
			}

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
	})
}

func TestGossipSubDiscoveryAfterBootstrap(t *testing.T) {
	synctestTest(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		// Setup Discovery server and pubsub clients
		partitionSize := GossipSubDlo - 1
		numHosts := partitionSize * 2
		const ttl = 1 * time.Minute

		const topic = "foobar"

		server1, server2 := newDiscoveryServer(), newDiscoveryServer()
		discOpts := []discovery.Option{discovery.Limit(numHosts), discovery.TTL(ttl)}

		// Put the pubsub clients into two partitions
		hosts := getDefaultHosts(t, numHosts)
		psubs := make([]*PubSub, numHosts)
		topicHandlers := make([]*Topic, numHosts)

		for i, h := range hosts {
			s := server1
			if i >= partitionSize {
				s = server2
			}
			disc := &mockDiscoveryClient{h, s}
			ps := getGossipsub(ctx, h, WithDiscovery(disc, WithDiscoveryOpts(discOpts...)))
			psubs[i] = ps
			topicHandlers[i], _ = ps.Join(topic)
		}

		msgs := make([]*Subscription, numHosts)
		for i, th := range topicHandlers {
			subch, err := th.Subscribe()
			if err != nil {
				t.Fatal(err)
			}

			msgs[i] = subch
		}

		// Wait for network to finish forming then join the partitions via discovery
		for _, ps := range psubs {
			waitUntilGossipsubMeshCount(ps, topic, partitionSize-1)
		}

		for i := range partitionSize {
			if _, err := server1.Advertise("floodsub:"+topic, *host.InfoFromHost(hosts[i+partitionSize]), ttl); err != nil {
				t.Fatal(err)
			}
		}

		// Wait for discovery to connect the partitions
		time.Sleep(5 * time.Second)

		// test the mesh
		for i := range 100 {
			msg := fmt.Appendf(nil, "%d it's not a floooooood %d", i, i)

			owner := rand.Intn(numHosts)

			// Use partitionSize as readiness threshold: enough to confirm
			// cross-partition discovery worked, but within GossipSubD mesh limit.
			if err := topicHandlers[owner].Publish(ctx, msg, WithReadiness(MinTopicSize(partitionSize))); err != nil {
				t.Fatal(err)
			}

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
	})
}

//lint:ignore U1000 used only by skipped tests at present
func waitUntilGossipsubMeshCount(ps *PubSub, topic string, count int) {
	done := false
	doneCh := make(chan bool, 1)
	rt := ps.rt.(*GossipSubRouter)
	for !done {
		ps.eval <- func() {
			doneCh <- len(rt.mesh[topic]) == count
		}
		done = <-doneCh
		if !done {
			time.Sleep(100 * time.Millisecond)
		}
	}
}
