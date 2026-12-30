package pubsub

import (
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/libp2p/go-libp2p/core/peer"

	pb "github.com/libp2p/go-libp2p-pubsub/pb"
)

// requestTracker stores which peers offer the messages that the router still needs, so that it can
// request each message from one of them at a time. An offer is an announcement (IHAVE) of one message
// by one peer.
//
// The router picks the peers and sends the requests on its event loop (requestMessages). As a tracer,
// the requestTracker sees when a request leaves the send queue, when it is dropped, and when a message
// needs no more requests.
type requestTracker struct {
	noopRawTracer
	gs *GossipSubRouter

	sync.Mutex
	messages map[string]*neededMessage
	// number of offers stored for each peer
	offers map[peer.ID]int
	// peers whose send queue was full, or too slow for a request, since the last heartbeat
	full map[peer.ID]struct{}
}

type neededMessage struct {
	offers map[peer.ID]*offer

	// The last request: the peer that it went to, when it was queued, and when its window ends. The
	// window starts once the request is sent, so windowEnd is zero while it waits in the send queue.
	asked     peer.ID
	queued    time.Time
	windowEnd time.Time

	// the copies that have arrived and whose validation isn't over
	copies map[*Message]struct{}
	// whether a copy has arrived since the last request
	arrived bool
	// when the router sent an IDONTWANT to the peers: they ignore requests until it expires
	declined map[peer.ID]time.Time
}

type offer struct {
	topic     string
	announced time.Time // the last IHAVE
	requests  int       // number of requests that the peer counts
	requested time.Time // the last one, or zero
}

// ignores returns whether p probably ignores requests for the message after an IDONTWANT.
func (rt *requestTracker) ignores(p peer.ID, m *neededMessage, now time.Time) bool {
	params := &rt.gs.params
	at, ok := m.declined[p]
	return ok && now.Sub(at) < time.Duration(params.IDontWantMessageTTL)*params.HeartbeatInterval
}

// requested returns whether a request for the message is open.
func (m *neededMessage) requested(now time.Time) bool {
	return m.asked != "" && (m.windowEnd.IsZero() || now.Before(m.windowEnd))
}

func newRequestTracker(gs *GossipSubRouter) *requestTracker {
	return &requestTracker{
		gs:       gs,
		messages: make(map[string]*neededMessage),
		offers:   make(map[peer.ID]int),
		full:     make(map[peer.ID]struct{}),
	}
}

// addOffer stores that p announced a message, or renews its earlier offer.
func (rt *requestTracker) addOffer(p peer.ID, topic, mid string) {
	rt.Lock()
	defer rt.Unlock()

	m, ok := rt.messages[mid]
	if ok {
		if o, ok := m.offers[p]; ok {
			o.topic, o.announced = topic, time.Now()
			return
		}
	}
	if rt.offers[p] >= rt.gs.params.MaxOffersPerPeer {
		return
	}
	if !ok {
		m = rt.addMessage(mid)
	}
	m.offers[p] = &offer{topic: topic, announced: time.Now()}
	rt.offers[p]++
}

// offerTTL returns the time after which an offer is no longer used.
func (rt *requestTracker) offerTTL() time.Duration {
	params := &rt.gs.params
	return min(params.OfferTTL, time.Duration(params.HistoryLength)*params.HeartbeatInterval)
}

func (rt *requestTracker) addMessage(mid string) *neededMessage {
	m := &neededMessage{offers: make(map[peer.ID]*offer)}
	rt.messages[mid] = m
	return m
}

// arrived notes that copies of messages have arrived, which are validated next. The router requests a
// message again only if it loses the copy before validation has accepted, rejected or ignored it.
func (rt *requestTracker) arrived(msgs []*Message) {
	if rt == nil {
		return
	}

	rt.Lock()
	defer rt.Unlock()

	for _, msg := range msgs {
		mid := rt.gs.p.idGen.ID(msg)
		m, ok := rt.messages[mid]
		if !ok {
			m = rt.addMessage(mid)
		}
		if m.copies == nil {
			m.copies = make(map[*Message]struct{})
		}
		m.copies[msg] = struct{}{}
		m.arrived = true
	}
}

func (rt *requestTracker) dropOffer(m *neededMessage, p peer.ID) {
	delete(m.offers, p)
	rt.offers[p]--
	if rt.offers[p] == 0 {
		delete(rt.offers, p)
	}
}

// requestMessages requests each of the messages from one peer that offers it, unless a request for it
// is open. The requests to one peer go out in one RPC. Only called from the event loop.
func (gs *GossipSubRouter) requestMessages(mids []string) {
	if len(mids) == 0 {
		return
	}

	// a limit can stop some of the requests: don't favor any message
	shuffleStrings(mids)

	requests := make(map[peer.ID][]string)
	for _, mid := range mids {
		if p, ok := gs.requests.next(mid); ok {
			requests[p] = append(requests[p], mid)
		}
	}

	for p, mids := range requests {
		iwant := []*pb.ControlIWant{{MessageIDs: mids}}
		gs.sendRPC(p, rpcWithControl(nil, nil, iwant, nil, nil, nil), false)
		gs.withdrawAfterTimeout(p, mids)
	}
}

// withdrawAfterTimeout calls withdrawRequests after the RequestQueueTimeout, if there is one.
func (gs *GossipSubRouter) withdrawAfterTimeout(p peer.ID, mids []string) {
	if gs.params.RequestQueueTimeout > 0 && len(mids) > 0 {
		gs.runAfter(gs.params.RequestQueueTimeout, func() { gs.withdrawRequests(p, mids) })
	}
}

// withdrawRequests takes the stuck requests for the messages out of p's send queue. It drops them as a
// full queue would, so the requestTracker turns to the other offers. Only called from the event loop.
func (gs *GossipSubRouter) withdrawRequests(p peer.ID, mids []string) {
	stuck, waiting := gs.requests.stuck(p, mids)
	if q, ok := gs.p.peers[p]; ok && len(stuck) > 0 {
		for _, rpc := range q.withdraw(stuck) {
			gs.doDropRPC(rpc, p, "requests waited too long in the queue")
		}
	}
	gs.withdrawAfterTimeout(p, waiting)
}

// stuck looks at the messages whose request to p has waited in the send queue for the timeout. It returns
// those that another peer can be asked for, or whose offer is too old, and those whose request waits on.
// While a copy is on its way through validation, the router asks nobody.
func (rt *requestTracker) stuck(p peer.ID, mids []string) (stuck map[string]struct{}, waiting []string) {
	rt.Lock()
	defer rt.Unlock()

	now := time.Now()
	stuck = make(map[string]struct{})
	for _, mid := range mids {
		m, ok := rt.messages[mid]
		if !ok || m.asked != p || !m.windowEnd.IsZero() || now.Sub(m.queued) < rt.gs.params.RequestQueueTimeout {
			continue // sent, dropped, or queued again since, with a timeout of its own
		}
		o, offered := m.offers[p]
		withdraw := !offered || now.Sub(o.announced) >= rt.offerTTL()
		if !withdraw && len(m.copies) == 0 {
			for other, o := range m.offers {
				if other != p && !rt.ignores(other, m, now) && rt.usable(other, o, now) {
					withdraw = true
					break
				}
			}
		}
		if withdraw {
			stuck[mid] = struct{}{}
		} else {
			waiting = append(waiting, mid)
		}
	}
	return stuck, waiting
}

// next chooses the peer that the message is requested from now, and records the request. It returns
// false if there is nothing to request, or nobody to request it from.
func (rt *requestTracker) next(mid string) (peer.ID, bool) {
	gs := rt.gs

	rt.Lock()
	defer rt.Unlock()

	now := time.Now()
	m, ok := rt.messages[mid]
	if !ok || m.requested(now) || len(m.copies) > 0 || gs.p.seenMessage(mid) {
		return "", false
	}

	// Peers that ignore requests for the message come last. Among the others, those that weren't asked
	// yet come first, then the one asked longest ago. Among equal peers the order is random: if all
	// routers preferred the same peers, these would get most of the requests.
	peers := slices.Collect(maps.Keys(m.offers))
	shufflePeers(peers)
	slices.SortFunc(peers, func(a, b peer.ID) int {
		if ignored := rt.ignores(a, m, now); ignored != rt.ignores(b, m, now) {
			if ignored {
				return 1
			}
			return -1
		}
		return m.offers[a].requested.Compare(m.offers[b].requested)
	})

	for _, p := range peers {
		if !rt.usable(p, m.offers[p], now) {
			continue
		}
		gs.iasked[p]++
		m.asked, m.queued, m.windowEnd, m.arrived = p, now, time.Time{}, false
		return p, true
	}
	return "", false
}

// usable returns whether the message can be requested from p now.
func (rt *requestTracker) usable(p peer.ID, o *offer, now time.Time) bool {
	gs := rt.gs
	_, joined := gs.mesh[o.topic]
	_, connected := gs.peers[p] // false while the outbound stream isn't open yet
	_, full := rt.full[p]
	return joined && connected && !full && gs.p.peerFilter(p, o.topic) &&
		now.Sub(o.announced) < rt.offerTTL() &&
		o.requests < gs.params.GossipRetransmission && // the peer ignores further requests
		gs.iasked[p] < gs.params.MaxIHaveLength &&
		gs.score.Score(p) >= gs.gossipThreshold
}

// expireOffers drops the old offers, and returns the messages that are left and for which no request is
// open. The heartbeat requests them, because a limit that stopped a request may have been reset.
func (rt *requestTracker) expireOffers() []string {
	if rt == nil {
		return nil
	}

	rt.Lock()
	defer rt.Unlock()

	clear(rt.full)

	now := time.Now()
	ttl := rt.offerTTL()
	var mids []string
	for mid, m := range rt.messages {
		for p, o := range m.offers {
			if now.Sub(o.announced) >= ttl {
				rt.dropOffer(m, p)
			}
		}
		if rt.gs.p.deliveredMessages.Has(mid) { // by the router itself, which tracers aren't told
			rt.drop(mid, m)
			continue
		}
		for p := range m.declined {
			if !rt.ignores(p, m, now) {
				delete(m.declined, p)
			}
		}
		if m.requested(now) || len(m.copies) > 0 {
			continue
		}
		if len(m.offers) == 0 {
			// a peer that ignores requests may still announce the message
			if len(m.declined) == 0 {
				delete(rt.messages, mid)
			}
			continue
		}
		mids = append(mids, mid)
	}
	return mids
}

// queuedRequests calls f for each message that rpc requests from p, and returns their IDs. The rpc has
// just left the send queue, or didn't get into it.
func (rt *requestTracker) queuedRequests(rpc *RPC, p peer.ID, f func(mid string, m *neededMessage)) []string {
	var mids []string
	for _, iwant := range rpc.GetControl().GetIwant() {
		for _, mid := range iwant.GetMessageIDs() {
			if m, ok := rt.messages[mid]; ok && m.asked == p && m.windowEnd.IsZero() {
				f(mid, m)
				mids = append(mids, mid)
			}
		}
	}
	return mids
}

func (rt *requestTracker) requestAfter(d time.Duration, mids []string) {
	if len(mids) == 0 {
		return
	}
	rt.gs.runAfter(d, func() { rt.gs.requestMessages(mids) })
}

var _ RawTracer = (*requestTracker)(nil)

// SendRPCCompleted starts the window of the requests in the RPC. From now on the peer can answer, so its
// promise counts too. It also takes note of each IDONTWANT in the RPC.
func (rt *requestTracker) SendRPCCompleted(rpc *RPC, p peer.ID, _ time.Duration) {
	ctl := rpc.GetControl()
	if len(ctl.GetIwant()) == 0 && len(ctl.GetIdontwant()) == 0 {
		return
	}

	rt.Lock()
	defer rt.Unlock()

	now := time.Now()
	for _, idontwant := range ctl.GetIdontwant() {
		for _, mid := range idontwant.GetMessageIDs() {
			m, ok := rt.messages[mid]
			if !ok {
				if rt.gs.p.seenMessage(mid) {
					continue // it needs no more requests
				}
				// the router has lost the message, and forgotten it before the IDONTWANT went out
				m = rt.addMessage(mid)
			}
			if m.declined == nil {
				m.declined = make(map[peer.ID]time.Time)
			}
			m.declined[p] = now
		}
	}

	window := rt.gs.params.IWantWindow
	var promised []string
	mids := rt.queuedRequests(rpc, p, func(mid string, m *neededMessage) {
		m.windowEnd = now.Add(window)
		ignored := rt.ignores(p, m, now)
		// Once a copy has arrived, the peer's answer may be a duplicate, which doesn't fulfil a promise.
		if !m.arrived && !ignored {
			promised = append(promised, mid)
		}
		if o, ok := m.offers[p]; ok {
			o.requested = now
			if !ignored {
				o.requests++
			}
		}
	})
	if len(promised) > 0 {
		rt.gs.gossipTracer.AddPromise(p, promised)
	}
	rt.requestAfter(window, mids)
}

// DropRPC turns to the other offers for the messages that the RPC requested.
func (rt *requestTracker) DropRPC(rpc *RPC, p peer.ID) {
	if len(rpc.GetControl().GetIwant()) == 0 {
		return
	}

	rt.Lock()
	defer rt.Unlock()

	mids := rt.queuedRequests(rpc, p, func(_ string, m *neededMessage) { m.asked = "" })
	if len(mids) > 0 {
		rt.full[p] = struct{}{}
		rt.requestAfter(0, mids)
	}
}

// OnClosedOutboundStream drops the offers of a peer that is gone, and ends the requests to it.
func (rt *requestTracker) OnClosedOutboundStream(p peer.ID) {
	rt.Lock()
	defer rt.Unlock()

	var mids []string
	for mid, m := range rt.messages {
		if _, ok := m.offers[p]; ok {
			rt.dropOffer(m, p)
		}
		delete(m.declined, p)
		if m.asked == p {
			m.asked = ""
			mids = append(mids, mid)
		}
	}
	delete(rt.full, p) // it gets a new queue if it comes back
	rt.requestAfter(0, mids)
}

// DeliverMessage drops the offers of a message that was accepted.
func (rt *requestTracker) DeliverMessage(msg *Message) {
	rt.forget(msg)
}

// RejectMessage drops the offers of a message that validation has rejected or ignored. If the copy was
// lost before a verdict, or if its signature is wrong, another copy can still be valid: the message is
// requested again.
func (rt *requestTracker) RejectMessage(msg *Message, reason string) {
	switch reason {
	case RejectValidationFailed, RejectValidationIgnored:
		rt.forget(msg)
	case RejectValidationQueueFull, RejectValidationThrottled, RejectInvalidSignature:
		rt.copyDone(msg)
	}
}

// DuplicateMessage is called for a copy that another one has overtaken on the way to validation, too.
func (rt *requestTracker) DuplicateMessage(msg *Message) {
	rt.copyDone(msg)
}

// copyDone notes that validation gives no verdict on the message from this copy. If it was the last one,
// the message is requested again, unless validation has marked it as seen for good.
func (rt *requestTracker) copyDone(msg *Message) {
	mid := rt.gs.p.idGen.ID(msg)

	rt.Lock()
	defer rt.Unlock()

	m, ok := rt.messages[mid]
	if !ok {
		return
	}
	delete(m.copies, msg)
	if len(m.copies) == 0 && len(m.offers) > 0 && !m.requested(time.Now()) {
		rt.requestAfter(0, []string{mid})
	}
}

func (rt *requestTracker) forget(msg *Message) {
	mid := rt.gs.p.idGen.ID(msg)

	rt.Lock()
	defer rt.Unlock()

	if m, ok := rt.messages[mid]; ok {
		rt.drop(mid, m)
	}
}

func (rt *requestTracker) drop(mid string, m *neededMessage) {
	for p := range m.offers {
		rt.dropOffer(m, p)
	}
	delete(rt.messages, mid)
}
