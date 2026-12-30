package pubsub

import (
	"sync"
	"time"

	"github.com/libp2p/go-libp2p/core/peer"
)

// ownMessages holds the messages that the router has published itself and doesn't gossip about yet, so
// that answers to requests don't compete with the pushes for its uplink. As a tracer, it sees which
// pushes have left the send queues; those methods run on the sending goroutines, too.
type ownMessages struct {
	noopRawTracer
	gs *GossipSubRouter

	sync.Mutex
	held map[string]*ownMessage // by message ID
	rpcs map[*RPC]*ownMessage   // the same messages, by the RPC that pushes them
}

type ownMessage struct {
	msg        *Message
	rpc        *RPC                 // nil if the message is pushed to nobody
	pushing    map[peer.ID]struct{} // the peers whose send queue still has the push
	shown      bool                 // whether a peer has sent an IHAVE or IDONTWANT for the message
	heartbeats int                  // the number of heartbeats that left the message out
}

func newOwnMessages(gs *GossipSubRouter) *ownMessages {
	return &ownMessages{gs: gs, held: make(map[string]*ownMessage), rpcs: make(map[*RPC]*ownMessage)}
}

// hold puts a message in the cache, but keeps it out of the gossip until it is released.
func (om *ownMessages) hold(msg *Message) *ownMessage {
	om.Lock()
	defer om.Unlock()

	mid := om.gs.mcache.hold(msg)
	if old, ok := om.held[mid]; ok {
		delete(om.rpcs, old.rpc) // published again after the seen cache has forgotten it
	}
	m := &ownMessage{msg: msg, pushing: make(map[peer.ID]struct{})}
	om.held[mid] = m
	return m
}

// push notes that rpc, the same one for all peers, is about to push a held message to p.
func (om *ownMessages) push(m *ownMessage, rpc *RPC, p peer.ID) {
	om.Lock()
	defer om.Unlock()

	m.rpc = rpc
	m.pushing[p] = struct{}{}
	om.rpcs[rpc] = m
}

// shown notes that a peer has sent an IHAVE or IDONTWANT for a message.
func (om *ownMessages) shown(mid string) {
	if om == nil {
		return
	}

	om.Lock()
	defer om.Unlock()

	if m, ok := om.held[mid]; ok {
		m.shown = true
	}
}

// release lets the current heartbeat gossip about the messages whose wait is over: no push is left to
// send, a peer has shown that it has the message, or OwnGossipWait heartbeats have left it out.
func (om *ownMessages) release() {
	if om == nil {
		return
	}

	om.Lock()
	defer om.Unlock()

	for mid, m := range om.held {
		if len(m.pushing) > 0 && !m.shown && m.heartbeats < om.gs.params.OwnGossipWait {
			m.heartbeats++
			continue
		}
		om.gs.mcache.Put(m.msg)
		delete(om.held, mid)
		delete(om.rpcs, m.rpc)
	}
}

var _ RawTracer = (*ownMessages)(nil)

func (om *ownMessages) SendRPCCompleted(rpc *RPC, p peer.ID, _ time.Duration) {
	om.pushed(rpc, p)
}

func (om *ownMessages) DropRPC(rpc *RPC, p peer.ID) {
	om.pushed(rpc, p)
}

// pushed notes that a push to p is sent or dropped. It goes by the RPC, not by the message, because an
// answer to a request can carry the same message to the same peer.
func (om *ownMessages) pushed(rpc *RPC, p peer.ID) {
	om.Lock()
	defer om.Unlock()

	if m, ok := om.rpcs[rpc]; ok {
		delete(m.pushing, p)
	}
}

// OnClosedOutboundStream drops the pushes to p, which aren't reported any more.
func (om *ownMessages) OnClosedOutboundStream(p peer.ID) {
	om.Lock()
	defer om.Unlock()

	for _, m := range om.held {
		delete(m.pushing, p)
	}
}
