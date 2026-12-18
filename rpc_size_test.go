package pubsub

import (
	"bytes"
	"fmt"
	"math"
	"slices"
	"strings"
	"testing"

	pb "github.com/libp2p/go-libp2p-pubsub/pb"
	"github.com/libp2p/go-libp2p/core/peer"
	"google.golang.org/protobuf/proto"
)

// controlRPCSizeViaTempStruct is the straightforward implementation that
// allocates a temporary pb.RPC. It's kept here only as a reference oracle to
// verify that the allocation-free controlRPCSize produces identical results.
func controlRPCSizeViaTempStruct(rpc *RPC) int {
	if rpc == nil {
		return 0
	}
	return proto.Size(&pb.RPC{
		Subscriptions: rpc.Subscriptions,
		Control:       rpc.Control,
	})
}

func TestControlRPCSize(t *testing.T) {
	topic := "some-topic"
	subscribe := true
	unsubscribe := false

	// Typical gossipsub message IDs are from+seqno (roughly 40 bytes).
	msgIDs := func(n, size int) []string {
		ids := make([]string, n)
		b := make([]byte, size)
		for i := range ids {
			b[0] = byte(i)
			ids[i] = string(b)
		}
		return ids
	}

	typicalMsgIDs := msgIDs(10, 40)
	publishMsg := &pb.Message{
		Data:  make([]byte, 256),
		Topic: &topic,
	}

	cases := []struct {
		name string
		rpc  *RPC
	}{
		{
			name: "empty",
			rpc:  &RPC{},
		},
		{
			name: "emptyControl",
			rpc:  &RPC{RPC: pb.RPC{Control: &pb.ControlMessage{}}},
		},
		{
			name: "emptySubscriptions",
			rpc:  &RPC{RPC: pb.RPC{Subscriptions: []*pb.RPC_SubOpts{{}, {}}}},
		},
		{
			name: "subscription",
			rpc: &RPC{
				RPC: pb.RPC{
					Subscriptions: []*pb.RPC_SubOpts{
						{Subscribe: &subscribe, Topicid: &topic},
					},
				},
			},
		},
		{
			name: "unsubscribe",
			rpc: &RPC{
				RPC: pb.RPC{
					Subscriptions: []*pb.RPC_SubOpts{
						{Subscribe: &unsubscribe, Topicid: &topic},
					},
				},
			},
		},
		{
			name: "multipleSubscriptions",
			rpc: &RPC{
				RPC: pb.RPC{
					Subscriptions: []*pb.RPC_SubOpts{
						{Subscribe: &subscribe, Topicid: &topic},
						{Subscribe: &subscribe, Topicid: strPtr("other-topic")},
						{Subscribe: &unsubscribe, Topicid: strPtr("old-topic")},
					},
				},
			},
		},
		{
			name: "graftPrune",
			rpc: rpcWithControl(nil, nil, nil,
				[]*pb.ControlGraft{{TopicID: &topic}},
				[]*pb.ControlPrune{{TopicID: strPtr("other-topic")}},
				nil,
			),
		},
		{
			name: "ihaveSmall",
			rpc: rpcWithControl(nil,
				[]*pb.ControlIHave{{TopicID: &topic, MessageIDs: typicalMsgIDs[:3]}},
				nil, nil, nil, nil,
			),
		},
		{
			name: "ihaveTypical",
			rpc: rpcWithControl(nil,
				[]*pb.ControlIHave{{TopicID: &topic, MessageIDs: typicalMsgIDs}},
				nil, nil, nil, nil,
			),
		},
		{
			name: "iwantSmall",
			rpc: rpcWithControl(nil, nil,
				[]*pb.ControlIWant{{MessageIDs: typicalMsgIDs[:3]}},
				nil, nil, nil,
			),
		},
		{
			name: "ihaveIwantResponse",
			rpc: rpcWithControl(nil,
				[]*pb.ControlIHave{{TopicID: &topic, MessageIDs: typicalMsgIDs[:5]}},
				[]*pb.ControlIWant{{MessageIDs: typicalMsgIDs[:2]}},
				nil, nil, nil,
			),
		},
		{
			name: "idontwant",
			rpc: rpcWithControl(nil, nil, nil, nil, nil,
				[]*pb.ControlIDontWant{{MessageIDs: typicalMsgIDs[:5]}},
			),
		},
		{
			name: "publishOnly",
			rpc:  rpcWithMessages(publishMsg),
		},
		{
			name: "publishWithControl",
			rpc: rpcWithControl(
				[]*pb.Message{publishMsg},
				[]*pb.ControlIHave{{TopicID: &topic, MessageIDs: typicalMsgIDs[:3]}},
				nil, nil, nil, nil,
			),
		},
		{
			name: "heartbeatControl",
			rpc: rpcWithControl(nil,
				[]*pb.ControlIHave{
					{TopicID: &topic, MessageIDs: typicalMsgIDs},
					{TopicID: strPtr("other-topic"), MessageIDs: typicalMsgIDs[:5]},
				},
				[]*pb.ControlIWant{{MessageIDs: typicalMsgIDs[:3]}},
				[]*pb.ControlGraft{{TopicID: strPtr("new-topic")}},
				[]*pb.ControlPrune{{TopicID: strPtr("old-topic")}},
				nil,
			),
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			size := controlRPCSize(tc.rpc)
			if want := controlRPCSizeViaTempStruct(tc.rpc); size != want {
				t.Fatalf("controlRPCSize=%d, want %d (temp-struct oracle)", size, want)
			}
			if allocs := testing.AllocsPerRun(100, func() {
				if got := controlRPCSize(tc.rpc); got != size {
					t.Fatalf("controlRPCSize changed from %d to %d", size, got)
				}
			}); allocs != 0 {
				t.Errorf("controlRPCSize allocated %v times per run, want 0", allocs)
			}
		})
	}
}

type splitSnapshot struct {
	subs      [][]byte
	msgs      [][]byte
	exts      [][]byte
	grafts    [][]byte
	prunes    [][]byte
	iwant     []string
	idontwant []string
	ihave     map[string][]string
}

func snapshotRPCs(t testing.TB, rpcs ...*RPC) splitSnapshot {
	t.Helper()
	marshal := func(m proto.Message) []byte {
		b, err := proto.Marshal(m)
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	snap := splitSnapshot{ihave: make(map[string][]string)}
	for _, r := range rpcs {
		for _, sub := range r.Subscriptions {
			snap.subs = append(snap.subs, marshal(sub))
		}
		for _, m := range r.Publish {
			snap.msgs = append(snap.msgs, marshal(m))
		}
		ctl := r.GetControl()
		if ctl == nil {
			continue
		}
		if ext := ctl.GetExtensions(); ext != nil {
			snap.exts = append(snap.exts, marshal(ext))
		}
		for _, g := range ctl.GetGraft() {
			snap.grafts = append(snap.grafts, marshal(g))
		}
		for _, p := range ctl.GetPrune() {
			snap.prunes = append(snap.prunes, marshal(p))
		}
		for _, iw := range ctl.GetIwant() {
			snap.iwant = append(snap.iwant, iw.GetMessageIDs()...)
		}
		for _, idw := range ctl.GetIdontwant() {
			snap.idontwant = append(snap.idontwant, idw.GetMessageIDs()...)
		}
		for _, ih := range ctl.GetIhave() {
			topic := ih.GetTopicID()
			if ih.TopicID == nil {
				topic = "<nil>"
			}
			snap.ihave[topic] = append(snap.ihave[topic], ih.GetMessageIDs()...)
		}
	}
	return snap
}

func assertByteSlicesEqual(t testing.TB, name string, want, got [][]byte) {
	t.Helper()
	if len(want) != len(got) {
		t.Fatalf("%s count mismatch: want %d, got %d", name, len(want), len(got))
	}
	for i := range want {
		if !bytes.Equal(want[i], got[i]) {
			t.Fatalf("%s[%d] mismatch: want %x, got %x", name, i, want[i], got[i])
		}
	}
}

func assertSnapshotsEqual(t testing.TB, want, got splitSnapshot) {
	t.Helper()
	assertByteSlicesEqual(t, "subscriptions", want.subs, got.subs)
	assertByteSlicesEqual(t, "publish", want.msgs, got.msgs)
	assertByteSlicesEqual(t, "extensions", want.exts, got.exts)
	assertByteSlicesEqual(t, "grafts", want.grafts, got.grafts)
	assertByteSlicesEqual(t, "prunes", want.prunes, got.prunes)
	if !slices.Equal(want.iwant, got.iwant) {
		t.Fatalf("iwant mismatch: want %d, got %d", len(want.iwant), len(got.iwant))
	}
	if !slices.Equal(want.idontwant, got.idontwant) {
		t.Fatalf("idontwant mismatch: want %d, got %d", len(want.idontwant), len(got.idontwant))
	}
	if len(want.ihave) != len(got.ihave) {
		t.Fatalf("ihave topic count mismatch: want %d (%v), got %d (%v)", len(want.ihave), want.ihave, len(got.ihave), got.ihave)
	}
	for topic, wantIDs := range want.ihave {
		if !slices.Equal(wantIDs, got.ihave[topic]) {
			t.Fatalf("ihave[%q] mismatch: want %d, got %d", topic, len(wantIDs), len(got.ihave[topic]))
		}
	}
}

// roundTripParts marshals every fragment, validates size and wire control limits,
// unmarshals back into fresh RPCs, and checks that no stray empty ControlMessage
// is attached to a subscriptions-only fragment.
func roundTripParts(t testing.TB, input *RPC, parts []*RPC, from peer.ID, limit, controlLimit int) []*RPC {
	t.Helper()
	inputHasNonEmptyControl := input.Control != nil && proto.Size(input.Control) > 0
	decoded := make([]*RPC, 0, len(parts))
	for i, part := range parts {
		if part.from != from {
			t.Fatalf("part %d: from=%q, want %q", i, part.from, from)
		}
		if inputHasNonEmptyControl && part.Control != nil && proto.Size(part.Control) == 0 {
			t.Fatalf("part %d: stray empty ControlMessage attached to fragment", i)
		}
		raw, err := proto.Marshal(&part.RPC)
		if err != nil {
			t.Fatalf("part %d: marshal failed: %v", i, err)
		}
		if len(raw) == 0 {
			t.Fatalf("part %d: unexpected empty wire RPC", i)
		}
		if len(raw) > limit {
			t.Fatalf("part %d: wire size %d exceeds limit %d", i, len(raw), limit)
		}
		if ctlSz := controlRPCSize(part); ctlSz > controlLimit {
			t.Fatalf("part %d: control size %d exceeds controlLimit %d", i, ctlSz, controlLimit)
		}
		if len(part.Publish) == 0 {
			if err := pb.ValidateRawRPCControlMessageSize(raw, controlLimit); err != nil {
				t.Fatalf("part %d: raw control validator rejected fragment: %v", i, err)
			}
		}
		out := &RPC{from: part.from}
		if err := proto.Unmarshal(raw, &out.RPC); err != nil {
			t.Fatalf("part %d: unmarshal failed: %v", i, err)
		}
		decoded = append(decoded, out)
	}
	return decoded
}

func TestRPCSplitCorrectness(t *testing.T) {
	from := peer.ID("peer-correctness")

	t.Run("empty RPC yields nothing", func(t *testing.T) {
		parts := slices.Collect((&RPC{from: from}).split(1024, 512))
		if len(parts) != 0 {
			t.Fatalf("expected 0 fragments for empty RPC, got %d", len(parts))
		}
	})

	t.Run("RPC within limits yields single exact copy", func(t *testing.T) {
		rpc := &RPC{
			from: from,
			RPC: pb.RPC{
				Subscriptions: []*pb.RPC_SubOpts{{
					Subscribe:              proto.Bool(true),
					Topicid:                proto.String("topic-1"),
					RequestsPartial:        proto.Bool(true),
					SupportsSendingPartial: proto.Bool(true),
				}},
				Control: &pb.ControlMessage{
					Extensions: &pb.ControlExtensions{
						PartialMessages: proto.Bool(true),
						TestExtension:   proto.Bool(true),
					},
					Graft: []*pb.ControlGraft{{TopicID: proto.String("topic-1")}},
				},
			},
		}
		parts := slices.Collect(rpc.split(1024, 512))
		if len(parts) != 1 {
			t.Fatalf("expected 1 fragment, got %d", len(parts))
		}
		if !proto.Equal(&rpc.RPC, &parts[0].RPC) {
			t.Fatal("single fragment did not match input RPC")
		}
	})

	t.Run("subopts partial flags and control extensions preserved across split", func(t *testing.T) {
		subs := make([]*pb.RPC_SubOpts, 12)
		for i := range subs {
			subs[i] = &pb.RPC_SubOpts{
				Subscribe:              proto.Bool(i%2 == 0),
				Topicid:                proto.String(fmt.Sprintf("topic-%02d", i)),
				RequestsPartial:        proto.Bool(i%3 == 0),
				SupportsSendingPartial: proto.Bool(i%4 == 0),
			}
		}
		rpc := &RPC{
			from: from,
			RPC: pb.RPC{
				Subscriptions: subs,
				Control: &pb.ControlMessage{
					Extensions: &pb.ControlExtensions{
						PartialMessages: proto.Bool(true),
						TestExtension:   proto.Bool(false),
					},
					Graft: []*pb.ControlGraft{
						{TopicID: proto.String("topic-00")},
						{TopicID: proto.String("topic-01")},
					},
				},
			},
		}

		// Split with both limit < controlLimit and controlLimit < limit.
		for _, tc := range []struct{ limit, ctl int }{
			{1024, 96},
			{96, 1024},
			{96, 96},
		} {
			parts := slices.Collect(rpc.split(tc.limit, tc.ctl))
			if len(parts) < 2 {
				t.Fatalf("limit=%d ctl=%d: expected split into multiple parts, got %d", tc.limit, tc.ctl, len(parts))
			}
			decoded := roundTripParts(t, rpc, parts, from, tc.limit, tc.ctl)
			assertSnapshotsEqual(t, snapshotRPCs(t, rpc), snapshotRPCs(t, decoded...))
		}
	})
}

func TestRPCSplitLimitsAndPreservation(t *testing.T) {
	from := peer.ID("sender-peer")
	makeIDs := func(prefix string, n, width int) []string {
		ids := make([]string, n)
		pad := strings.Repeat("x", max(0, width-len(prefix)-4))
		for i := range ids {
			ids[i] = fmt.Sprintf("%s%04d%s", prefix, i, pad)
		}
		return ids
	}

	topic1 := "topic-alpha"
	topic2 := "topic-beta"
	emptyTopic := ""
	backoff := uint64(60)

	cases := []struct {
		name         string
		rpc          *RPC
		limit        int
		controlLimit int
	}{
		{
			name: "subscriptions_split_by_control_limit",
			rpc: func() *RPC {
				subs := make([]*pb.RPC_SubOpts, 60)
				for i := range subs {
					subs[i] = &pb.RPC_SubOpts{Subscribe: proto.Bool(i%2 == 0), Topicid: proto.String(fmt.Sprintf("sub-topic-%03d", i))}
				}
				return &RPC{from: from, RPC: pb.RPC{Subscriptions: subs}}
			}(),
			limit:        4096,
			controlLimit: 180,
		},
		{
			name: "grafts_across_varint_boundary",
			rpc: func() *RPC {
				grafts := make([]*pb.ControlGraft, 100)
				for i := range grafts {
					grafts[i] = &pb.ControlGraft{TopicID: proto.String(fmt.Sprintf("graft-topic-%03d", i))}
				}
				return &RPC{from: from, RPC: pb.RPC{Control: &pb.ControlMessage{Graft: grafts}}}
			}(),
			limit:        4096,
			controlLimit: 200,
		},
		{
			name: "prunes_with_backoff_and_px_peers",
			rpc: func() *RPC {
				prunes := make([]*pb.ControlPrune, 50)
				for i := range prunes {
					prunes[i] = &pb.ControlPrune{
						TopicID: proto.String(fmt.Sprintf("prune-topic-%03d", i)),
						Backoff: &backoff,
						Peers: []*pb.PeerInfo{
							{PeerID: []byte("peer-1"), SignedPeerRecord: []byte("record-data-1")},
							{PeerID: []byte("peer-2"), SignedPeerRecord: []byte("record-data-2")},
						},
					}
				}
				return &RPC{from: from, RPC: pb.RPC{Control: &pb.ControlMessage{Prune: prunes}}}
			}(),
			limit:        4096,
			controlLimit: 320,
		},
		{
			name: "iwant_and_idontwant_multi_entry",
			rpc: &RPC{
				from: from,
				RPC: pb.RPC{
					Control: &pb.ControlMessage{
						Iwant: []*pb.ControlIWant{
							{MessageIDs: makeIDs("w1-", 80, 16)},
							{MessageIDs: nil},
							{MessageIDs: makeIDs("w2-", 80, 20)},
						},
						Idontwant: []*pb.ControlIDontWant{
							{MessageIDs: makeIDs("d1-", 80, 16)},
							{MessageIDs: makeIDs("d2-", 80, 20)},
						},
					},
				},
			},
			limit:        4096,
			controlLimit: 256,
		},
		{
			name: "ihave_multiple_topics_nil_empty_and_empty_ids",
			rpc: &RPC{
				from: from,
				RPC: pb.RPC{
					Control: &pb.ControlMessage{
						Ihave: []*pb.ControlIHave{
							{TopicID: &topic1, MessageIDs: makeIDs("h1-", 60, 18)},
							{TopicID: &topic2, MessageIDs: nil},
							{TopicID: nil, MessageIDs: makeIDs("hn-", 20, 14)},
							{TopicID: &emptyTopic, MessageIDs: makeIDs("he-", 20, 14)},
							{TopicID: &topic1, MessageIDs: makeIDs("h1b-", 40, 18)},
						},
					},
				},
			},
			limit:        4096,
			controlLimit: 220,
		},
		{
			name: "all_fields_combined",
			rpc: &RPC{
				from: from,
				RPC: pb.RPC{
					Subscriptions: []*pb.RPC_SubOpts{
						{Subscribe: proto.Bool(true), Topicid: &topic1},
						{Subscribe: proto.Bool(true), Topicid: &topic2},
					},
					Publish: []*pb.Message{
						{Topic: &topic1, Data: []byte(strings.Repeat("p", 120))},
						{Topic: &topic2, Data: []byte(strings.Repeat("q", 120))},
					},
					Control: &pb.ControlMessage{
						Extensions: &pb.ControlExtensions{PartialMessages: proto.Bool(true)},
						Graft:      []*pb.ControlGraft{{TopicID: &topic1}, {TopicID: &topic2}},
						Prune:      []*pb.ControlPrune{{TopicID: &topic1, Backoff: &backoff}},
						Iwant:      []*pb.ControlIWant{{MessageIDs: makeIDs("iw-", 50, 16)}},
						Idontwant:  []*pb.ControlIDontWant{{MessageIDs: makeIDs("idw-", 50, 16)}},
						Ihave: []*pb.ControlIHave{
							{TopicID: &topic1, MessageIDs: makeIDs("ih1-", 40, 16)},
							{TopicID: &topic2, MessageIDs: makeIDs("ih2-", 40, 16)},
						},
					},
				},
			},
			limit:        512,
			controlLimit: 256,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			want := snapshotRPCs(t, tc.rpc)
			parts := slices.Collect(tc.rpc.split(tc.limit, tc.controlLimit))
			if len(parts) < 2 {
				t.Fatalf("expected multiple split fragments, got %d", len(parts))
			}

			decoded := roundTripParts(t, tc.rpc, parts, from, tc.limit, tc.controlLimit)
			assertSnapshotsEqual(t, want, snapshotRPCs(t, decoded...))
		})
	}
}

func TestRPCSplitOversizedSingleItemsIsolated(t *testing.T) {
	const limit = 128
	const controlLimit = 128
	giant := strings.Repeat("Z", 200)
	small := "ok"

	cases := []struct {
		name string
		rpc  *RPC
	}{
		{
			name: "oversized_sub_in_middle",
			rpc: &RPC{RPC: pb.RPC{Subscriptions: []*pb.RPC_SubOpts{
				{Topicid: &small}, {Topicid: &giant}, {Topicid: &small},
			}}},
		},
		{
			name: "oversized_graft_first",
			rpc: &RPC{RPC: pb.RPC{Control: &pb.ControlMessage{
				Graft: []*pb.ControlGraft{{TopicID: &giant}, {TopicID: &small}},
			}}},
		},
		{
			name: "oversized_prune_middle",
			rpc: &RPC{RPC: pb.RPC{Control: &pb.ControlMessage{
				Prune: []*pb.ControlPrune{{TopicID: &small}, {TopicID: &giant}, {TopicID: &small}},
			}}},
		},
		{
			name: "oversized_iwant_id_first_and_middle",
			rpc: &RPC{RPC: pb.RPC{Control: &pb.ControlMessage{
				Iwant: []*pb.ControlIWant{{MessageIDs: []string{giant, small, giant, small}}},
			}}},
		},
		{
			name: "oversized_idontwant_id_middle",
			rpc: &RPC{RPC: pb.RPC{Control: &pb.ControlMessage{
				Idontwant: []*pb.ControlIDontWant{{MessageIDs: []string{small, giant, small}}},
			}}},
		},
		{
			name: "oversized_ihave_id_middle",
			rpc: &RPC{RPC: pb.RPC{Control: &pb.ControlMessage{
				Ihave: []*pb.ControlIHave{{TopicID: &small, MessageIDs: []string{small, giant, small}}},
			}}},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			want := snapshotRPCs(t, tc.rpc)
			parts := slices.Collect(tc.rpc.split(limit, controlLimit))

			oversizedCount := 0
			validCount := 0
			for i, part := range parts {
				if proto.Size(&part.RPC) == 0 {
					t.Fatalf("part %d: unexpected empty frame", i)
				}
				if part.exceedsSizeLimits(limit, controlLimit) {
					oversizedCount++
				} else {
					validCount++
				}
			}
			if oversizedCount == 0 {
				t.Fatal("expected at least one oversized fragment")
			}
			if validCount == 0 {
				t.Fatal("expected valid small items to still fit in non-oversized fragments")
			}
			got := snapshotRPCs(t, parts...)
			assertSnapshotsEqual(t, want, got)
		})
	}
}

func TestRPCSplitEarlyStop(t *testing.T) {
	topic := "topic"
	grafts := make([]*pb.ControlGraft, 200)
	for i := range grafts {
		grafts[i] = &pb.ControlGraft{TopicID: &topic}
	}
	pub := []*pb.Message{{Topic: &topic, Data: []byte("hello")}}
	rpc := &RPC{
		RPC: pb.RPC{
			Publish: pub,
			Control: &pb.ControlMessage{Graft: grafts},
		},
	}

	for stopAfter := 1; stopAfter <= 3; stopAfter++ {
		count := 0
		for range rpc.split(1024, 128) {
			count++
			if count == stopAfter {
				break
			}
		}
		if count != stopAfter {
			t.Fatalf("stopAfter=%d: got %d iterations", stopAfter, count)
		}
		if len(rpc.Publish) != 1 {
			t.Fatalf("stopAfter=%d: rpc.Publish was not restored", stopAfter)
		}
	}
}

func TestRPCSplitLargeScale(t *testing.T) {
	const n = 10000
	const limit = DefaultMaxMessageSize
	const controlLimit = 4096

	topic := "/app/v1/messages/topic-main-channel-00"
	backoff := uint64(60)

	prunes := make([]*pb.ControlPrune, n)
	grafts := make([]*pb.ControlGraft, n)
	subs := make([]*pb.RPC_SubOpts, n)
	ids := make([]string, n)
	for i := range n {
		prunes[i] = &pb.ControlPrune{TopicID: &topic, Backoff: &backoff}
		grafts[i] = &pb.ControlGraft{TopicID: &topic}
		subs[i] = &pb.RPC_SubOpts{Subscribe: proto.Bool(true), Topicid: &topic}
		ids[i] = fmt.Sprintf("msg-%06d-abcdef", i)
	}

	rpc := &RPC{
		RPC: pb.RPC{
			Subscriptions: subs,
			Control: &pb.ControlMessage{
				Graft:     grafts,
				Prune:     prunes,
				Iwant:     []*pb.ControlIWant{{MessageIDs: ids}},
				Idontwant: []*pb.ControlIDontWant{{MessageIDs: ids}},
				Ihave:     []*pb.ControlIHave{{TopicID: &topic, MessageIDs: ids}},
			},
		},
	}

	want := snapshotRPCs(t, rpc)
	parts := slices.Collect(rpc.split(limit, controlLimit))
	for i, part := range parts {
		if proto.Size(&part.RPC) > limit || controlRPCSize(part) > controlLimit {
			t.Fatalf("part %d exceeded limits: size=%d ctl=%d", i, proto.Size(&part.RPC), controlRPCSize(part))
		}
		raw, err := proto.Marshal(&part.RPC)
		if err != nil {
			t.Fatal(err)
		}
		if err := pb.ValidateRawRPCControlMessageSize(raw, controlLimit); err != nil {
			t.Fatalf("part %d failed raw control validator: %v", i, err)
		}
	}
	assertSnapshotsEqual(t, want, snapshotRPCs(t, parts...))
}

func TestRPCSplitPacking(t *testing.T) {
	const limit = DefaultMaxMessageSize
	const controlLimit = DefaultMaxControlMessageSize
	const minFill = controlLimit - splitSizeMargin - controlLimit/1000

	topic := "/app/v1/messages/topic-main-channel-00"
	backoff := uint64(60)
	makeIDs := func(n, width int) []string {
		ids := make([]string, n)
		for i := range ids {
			ids[i] = fmt.Sprintf("%0*d", width, i)
		}
		return ids
	}

	prunes := make([]*pb.ControlPrune, 60000)
	for i := range prunes {
		prunes[i] = &pb.ControlPrune{TopicID: &topic, Backoff: &backoff}
	}
	ihaves := make([]*pb.ControlIHave, 64)
	for i := range ihaves {
		ihaveTopic := fmt.Sprintf("/app/v1/messages/subnet_%d/channel", i)
		ihaves[i] = &pb.ControlIHave{TopicID: &ihaveTopic, MessageIDs: makeIDs(1500, 20)}
	}

	cases := []struct {
		name string
		ctl  *pb.ControlMessage
	}{
		{"prunes", &pb.ControlMessage{Prune: prunes}},
		{"iwant_20B_ids", &pb.ControlMessage{Iwant: []*pb.ControlIWant{{MessageIDs: makeIDs(100000, 20)}}}},
		{"idontwant_8B_ids", &pb.ControlMessage{Idontwant: []*pb.ControlIDontWant{{MessageIDs: makeIDs(200000, 8)}}}},
		{"ihave_64_topics_20B_ids", &pb.ControlMessage{Ihave: ihaves}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rpc := &RPC{RPC: pb.RPC{Control: tc.ctl}}
			parts := slices.Collect(rpc.split(limit, controlLimit))
			if len(parts) < 3 {
				t.Fatalf("expected at least 3 fragments, got %d", len(parts))
			}
			for i, part := range parts {
				size := proto.Size(&part.RPC)
				if part.exceedsSizeLimits(limit, controlLimit) {
					t.Fatalf("part %d exceeded limits: size=%d", i, size)
				}
				if i < len(parts)-1 && size < minFill {
					t.Fatalf("part %d is loosely packed: size=%d, want >= %d", i, size, minFill)
				}
			}
		})
	}
}

func FuzzRPCSplitControlAndLimits(f *testing.F) {
	f.Add([]byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10}, 512, 128)
	f.Add([]byte{255, 10, 20, 30, 40, 50, 60, 70, 80, 90, 100}, 1024, 256)
	f.Add([]byte{0, 0, 0, 0, 0, 0}, 200, 100)
	f.Add([]byte{7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20}, 2048, 96)

	f.Fuzz(func(t *testing.T, data []byte, rawLimit int, rawControlLimit int) {
		// Derive bounded limits (including cases where controlLimit < limit and limit < controlLimit).
		limit := 128 + int(uint(rawLimit)%4096)
		controlLimit := 128 + int(uint(rawControlLimit)%4096)
		effLimit := min(limit, controlLimit)

		// Build an RPC whose individual items all fit comfortably inside effLimit.
		maxItemLen := max(1, min(32, effLimit/4))
		nextByte := func() byte {
			if len(data) == 0 {
				return 0
			}
			b := data[0]
			data = data[1:]
			return b
		}
		nextStr := func() string {
			l := int(nextByte()) % maxItemLen
			if l > len(data) {
				l = len(data)
			}
			s := string(data[:l])
			data = data[l:]
			return s
		}

		from := peer.ID("fuzz-peer")
		rpc := &RPC{from: from}

		nSubs := int(nextByte()) % 24
		for range nSubs {
			sub := nextByte()%2 == 0
			topic := nextStr()
			rpc.Subscriptions = append(rpc.Subscriptions, &pb.RPC_SubOpts{
				Subscribe: &sub,
				Topicid:   &topic,
			})
		}

		if nextByte()%2 == 1 {
			ctl := &pb.ControlMessage{}
			if nextByte()%2 == 1 {
				pm := nextByte()%2 == 1
				ctl.Extensions = &pb.ControlExtensions{PartialMessages: &pm}
			}
			for range int(nextByte()) % 24 {
				topic := nextStr()
				ctl.Graft = append(ctl.Graft, &pb.ControlGraft{TopicID: &topic})
			}
			for range int(nextByte()) % 24 {
				topic := nextStr()
				bo := uint64(nextByte())
				ctl.Prune = append(ctl.Prune, &pb.ControlPrune{TopicID: &topic, Backoff: &bo})
			}
			for range int(nextByte()) % 6 {
				var ids []string
				for range int(nextByte()) % 24 {
					ids = append(ids, nextStr())
				}
				ctl.Iwant = append(ctl.Iwant, &pb.ControlIWant{MessageIDs: ids})
			}
			for range int(nextByte()) % 6 {
				var ids []string
				for range int(nextByte()) % 24 {
					ids = append(ids, nextStr())
				}
				ctl.Idontwant = append(ctl.Idontwant, &pb.ControlIDontWant{MessageIDs: ids})
			}
			topics := []string{"t0", "t1", nextStr()}
			for range int(nextByte()) % 8 {
				var topicPtr *string
				switch nextByte() % 4 {
				case 0:
					topicPtr = nil
				case 1:
					s := topics[0]
					topicPtr = &s
				case 2:
					s := topics[1]
					topicPtr = &s
				default:
					s := topics[2]
					topicPtr = &s
				}
				var ids []string
				for range int(nextByte()) % 20 {
					ids = append(ids, nextStr())
				}
				ctl.Ihave = append(ctl.Ihave, &pb.ControlIHave{TopicID: topicPtr, MessageIDs: ids})
			}
			rpc.Control = ctl
		}

		want := snapshotRPCs(t, rpc)
		parts := slices.Collect(rpc.split(limit, controlLimit))

		decoded := roundTripParts(t, rpc, parts, from, limit, controlLimit)
		assertSnapshotsEqual(t, want, snapshotRPCs(t, decoded...))

		// Also verify extreme/tiny limits never panic.
		for _, extreme := range []int{0, 1, 10, math.MaxInt} {
			for range rpc.split(extreme, extreme) {
			}
		}
	})
}

func BenchmarkSplitRPCLargeControl(b *testing.B) {
	topic := "/app/v1/messages/topic-main-channel-00"
	backoff := uint64(60)
	prunes := make([]*pb.ControlPrune, 50000)
	for i := range prunes {
		prunes[i] = &pb.ControlPrune{TopicID: &topic, Backoff: &backoff}
	}
	pruneRPC := &RPC{RPC: pb.RPC{Control: &pb.ControlMessage{Prune: prunes}}}

	b.Run("50k_prunes", func(b *testing.B) {
		b.ResetTimer()
		for b.Loop() {
			for r := range pruneRPC.split(DefaultMaxMessageSize, DefaultMaxControlMessageSize) {
				if r.exceedsSizeLimits(DefaultMaxMessageSize, DefaultMaxControlMessageSize) {
					b.Fatal("split RPC exceeded limits")
				}
			}
		}
	})

	ids := make([]string, 5000)
	for i := range ids {
		ids[i] = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123"
	}
	iwantRPC := &RPC{RPC: pb.RPC{Control: &pb.ControlMessage{
		Iwant: []*pb.ControlIWant{{MessageIDs: ids}},
		Prune: prunes[:50],
	}}}

	b.Run("5k_iwant_plus_prunes", func(b *testing.B) {
		b.ResetTimer()
		for b.Loop() {
			for r := range iwantRPC.split(DefaultMaxMessageSize, DefaultMaxControlMessageSize) {
				if r.exceedsSizeLimits(DefaultMaxMessageSize, DefaultMaxControlMessageSize) {
					b.Fatal("split RPC exceeded limits")
				}
			}
		}
	})
}

func strPtr(s string) *string {
	return &s
}
