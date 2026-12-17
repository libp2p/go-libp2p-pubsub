package pubsub_pb

import (
	"bytes"
	"math"
	"strings"
	"testing"

	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

func TestValidateRawRPCControlMessageSizeRejectsOversizedControlField(t *testing.T) {
	topic := strings.Repeat("x", 32)
	msg := marshalTestMessage(t, &RPC{
		Control: &ControlMessage{
			Graft: []*ControlGraft{{TopicID: proto.String(topic)}},
		},
	})

	if err := ValidateRawRPCControlMessageSize(msg, 8); err == nil {
		t.Fatal("expected oversized control field error")
	} else if !isControlSizeErr(err) {
		t.Fatalf("expected control size error, got %v", err)
	}
}

func TestValidateRawRPCControlMessageSizeRejectsCumulativeControlFields(t *testing.T) {
	topic := strings.Repeat("x", 32)
	control := marshalTestMessage(t, &ControlMessage{
		Graft: []*ControlGraft{{TopicID: proto.String(topic)}},
	})
	msg := appendRawRPCControlField(nil, control)
	msg = appendRawRPCControlField(msg, control)

	if err := ValidateRawRPCControlMessageSize(msg, encodedRawRPCFieldSize(3, control)+1); err == nil {
		t.Fatal("expected cumulative oversized control field error")
	}
}

func TestValidateRawRPCControlMessageSizeRejectsCumulativeNonExemptFields(t *testing.T) {
	topic := strings.Repeat("x", 32)
	subscription := marshalTestMessage(t, &RPC_SubOpts{Topicid: proto.String(topic)})
	control := marshalTestMessage(t, &ControlMessage{
		Graft: []*ControlGraft{{TopicID: proto.String(topic)}},
	})
	msg := appendRawRPCSubscriptionField(nil, subscription)
	msg = appendRawRPCControlField(msg, control)

	limit := encodedRawRPCFieldSize(1, subscription) + encodedRawRPCFieldSize(3, control) - 1
	if err := ValidateRawRPCControlMessageSize(msg, limit); err == nil {
		t.Fatal("expected cumulative oversized non-exempt field error")
	}
}

func TestValidateRawRPCControlMessageSizeCountsFieldFraming(t *testing.T) {
	var msg []byte
	for range 3 {
		msg = appendRawRPCSubscriptionField(msg, nil)
	}

	if err := ValidateRawRPCControlMessageSize(msg, 5); err == nil {
		t.Fatal("expected field framing to exceed control size limit")
	}
}

func TestValidateRawRPCControlMessageSizeCountsUnknownTopLevelFields(t *testing.T) {
	msg := protowire.AppendTag(nil, 100, protowire.VarintType)
	msg = protowire.AppendVarint(msg, 1234)
	msg = protowire.AppendTag(msg, 101, protowire.BytesType)
	msg = protowire.AppendBytes(msg, []byte("not a protobuf message"))

	if err := ValidateRawRPCControlMessageSize(msg, len(msg)); err != nil {
		t.Fatalf("expected unknown top-level fields at exact limit to pass: %v", err)
	}
	if err := ValidateRawRPCControlMessageSize(msg, len(msg)-1); err == nil {
		t.Fatal("expected unknown top-level fields to exceed control size limit")
	}
}

func TestValidateRawRPCControlMessageSizeAllowsOversizedPublishAndPartialFields(t *testing.T) {
	topic := strings.Repeat("x", 32)

	msg := marshalTestMessage(t, &RPC{
		Publish: []*Message{{Topic: proto.String(topic), Data: []byte(strings.Repeat("x", 32))}},
		Partial: &PartialMessagesExtension{
			TopicID:        proto.String(topic),
			PartialMessage: []byte(strings.Repeat("x", 32)),
		},
	})

	if err := ValidateRawRPCControlMessageSize(msg, 38); err != nil {
		t.Fatal(err)
	}
}

func TestValidateRawRPCControlMessageSizeRejectsPublishWithLargeTopicOverhead(t *testing.T) {
	payload := []byte(strings.Repeat("x", 1024))
	shortTopicPublish := &Message{Topic: proto.String("x"), Data: payload}
	largeTopicPublish := &Message{Topic: proto.String(strings.Repeat("x", 64)), Data: payload}
	limit := encodedRawRPCPublishOverhead(t, shortTopicPublish)

	shortTopicMsg := marshalTestMessage(t, &RPC{Publish: []*Message{shortTopicPublish}})
	if err := ValidateRawRPCControlMessageSize(shortTopicMsg, limit); err != nil {
		t.Fatal(err)
	}

	largeTopicMsg := marshalTestMessage(t, &RPC{Publish: []*Message{largeTopicPublish}})
	if err := ValidateRawRPCControlMessageSize(largeTopicMsg, limit); err == nil {
		t.Fatal("expected large publish topic overhead to exceed control size limit")
	}
}

func TestValidateRawRPCControlMessageSizeRejectsCumulativePublishOverhead(t *testing.T) {
	payload := []byte(strings.Repeat("x", 32))
	publish := &Message{Topic: proto.String("a"), Data: payload}
	limit := encodedRawRPCPublishOverhead(t, publish)

	singlePublishMsg := marshalTestMessage(t, &RPC{Publish: []*Message{publish}})
	if err := ValidateRawRPCControlMessageSize(singlePublishMsg, limit); err != nil {
		t.Fatal(err)
	}

	multiplePublishMsg := marshalTestMessage(t, &RPC{
		Publish: []*Message{
			{Topic: proto.String("a"), Data: payload},
			{Topic: proto.String("b"), Data: payload},
			{Topic: proto.String("c"), Data: payload},
		},
	})
	if err := ValidateRawRPCControlMessageSize(multiplePublishMsg, limit); err == nil {
		t.Fatal("expected cumulative publish overhead to exceed control size limit")
	}
}

func TestValidateRawRPCControlMessageSizeAllowsControlFieldWithinLimit(t *testing.T) {
	topic := strings.Repeat("x", 32)
	msg := marshalTestMessage(t, &RPC{
		Control: &ControlMessage{
			Graft: []*ControlGraft{{TopicID: proto.String(topic)}},
		},
	})

	if err := ValidateRawRPCControlMessageSize(msg, 128); err != nil {
		t.Fatal(err)
	}
}

func TestValidateRawRPCControlMessageSizeRejectsMismatchedPublishWireType(t *testing.T) {
	payload := make([]byte, 256<<10)
	pubBody := marshalTestMessage(t, &Message{Data: payload})
	pubField := protowire.AppendTag(nil, rpcPublishFieldNumber, protowire.BytesType)
	pubField = protowire.AppendBytes(pubField, pubBody)

	controlBody := marshalTestMessage(t, &ControlMessage{
		Iwant: []*ControlIWant{{MessageIDs: []string{strings.Repeat("a", 64<<10)}}},
	})
	controlField := appendRawRPCControlField(nil, controlBody)

	raw := protowire.AppendTag(nil, rpcPublishFieldNumber, protowire.VarintType)
	raw = protowire.AppendVarint(raw, uint64(len(pubField)))
	raw = append(raw, pubField...)
	raw = append(raw, controlField...)

	for _, limit := range []int{1024, 64 << 10, 512 << 10, 1 << 20} {
		err := ValidateRawRPCControlMessageSize(raw, limit)
		if !isWireTypeErr(err) {
			t.Fatalf("limit=%d: expected invalid wire type error, got %v", limit, err)
		}
	}
}

func TestValidateRawRPCControlMessageSizeChecksExemptWireTypes(t *testing.T) {
	appendFieldWithType := func(dst []byte, num protowire.Number, typ protowire.Type) []byte {
		dst = protowire.AppendTag(dst, num, typ)
		switch typ {
		case protowire.VarintType:
			return protowire.AppendVarint(dst, 1)
		case protowire.Fixed64Type:
			return protowire.AppendFixed64(dst, 1)
		case protowire.Fixed32Type:
			return protowire.AppendFixed32(dst, 1)
		case protowire.StartGroupType:
			return protowire.AppendTag(dst, num, protowire.EndGroupType)
		default:
			panic("unexpected wire type")
		}
	}

	badWireTypes := []protowire.Type{
		protowire.VarintType,
		protowire.Fixed64Type,
		protowire.Fixed32Type,
		protowire.StartGroupType,
	}

	for _, fieldNum := range []protowire.Number{rpcPublishFieldNumber, rpcPartialFieldNumber} {
		for _, typ := range badWireTypes {
			raw := appendFieldWithType(nil, fieldNum, typ)
			err := ValidateRawRPCControlMessageSize(raw, 1<<20)
			if !isWireTypeErr(err) {
				t.Errorf("RPC field %d wire type %d: expected invalid wire type error, got %v", fieldNum, typ, err)
			}
		}
	}

	// Non-BytesType Message.data must be rejected.
	for _, typ := range badWireTypes {
		inner := appendFieldWithType(nil, msgDataFieldNumber, typ)
		raw := protowire.AppendTag(nil, rpcPublishFieldNumber, protowire.BytesType)
		raw = protowire.AppendBytes(raw, inner)
		err := ValidateRawRPCControlMessageSize(raw, 1<<20)
		if !isWireTypeErr(err) {
			t.Errorf("Message.data wire type %d: expected invalid wire type error, got %v", typ, err)
		}
	}
}

func TestValidateRawRPCControlMessageSizeMixedFieldsAndOrder(t *testing.T) {
	// Put Data FIRST inside Message, followed by other fields, then a Control
	// field at top level. Ensures validator never exits early after Data.
	var msgBody []byte
	data := bytes.Repeat([]byte("d"), 200)
	msgBody = protowire.AppendTag(msgBody, msgDataFieldNumber, protowire.BytesType)
	msgBody = protowire.AppendBytes(msgBody, data)
	msgBody = protowire.AppendTag(msgBody, 4, protowire.BytesType) // topic
	msgBody = protowire.AppendString(msgBody, "topic-after-data")
	msgBody = protowire.AppendTag(msgBody, 1, protowire.BytesType) // from
	msgBody = protowire.AppendBytes(msgBody, []byte("peer-from"))
	msgBody = protowire.AppendTag(msgBody, 99, protowire.VarintType) // unknown
	msgBody = protowire.AppendVarint(msgBody, 42)

	controlBody := marshalTestMessage(t, &ControlMessage{
		Graft: []*ControlGraft{{TopicID: proto.String("topic-after-data")}},
	})

	raw := protowire.AppendTag(nil, rpcPublishFieldNumber, protowire.BytesType)
	raw = protowire.AppendBytes(raw, msgBody)
	raw = appendRawRPCControlField(raw, controlBody)

	expected := len(raw) - protowire.SizeBytes(len(data))
	assertExactControlLimit(t, raw, expected)
}

func TestValidateRawRPCControlMessageSizeRejectsCorruptBytesAfterData(t *testing.T) {
	var msgBody []byte
	msgBody = protowire.AppendTag(msgBody, msgDataFieldNumber, protowire.BytesType)
	msgBody = protowire.AppendBytes(msgBody, []byte("valid-data"))
	// Truncated topic field after data.
	msgBody = protowire.AppendTag(msgBody, 4, protowire.BytesType)
	msgBody = protowire.AppendVarint(msgBody, 100)
	msgBody = append(msgBody, 'a', 'b')

	raw := protowire.AppendTag(nil, rpcPublishFieldNumber, protowire.BytesType)
	raw = protowire.AppendBytes(raw, msgBody)

	err := ValidateRawRPCControlMessageSize(raw, 1<<20)
	if err == nil {
		t.Fatal("expected parse error for corrupt bytes after Message.data")
	}
	if isControlSizeErr(err) {
		t.Fatalf("expected parse error, not size error: %v", err)
	}
}

func TestValidateRawRPCControlMessageSizeDuplicateExemptFields(t *testing.T) {
	t.Run("duplicate Message.data charges superseded earlier data in full", func(t *testing.T) {
		first := bytes.Repeat([]byte("a"), 500)
		second := []byte("b")

		var msgBody []byte
		msgBody = protowire.AppendTag(msgBody, msgDataFieldNumber, protowire.BytesType)
		msgBody = protowire.AppendBytes(msgBody, first)
		msgBody = protowire.AppendTag(msgBody, msgDataFieldNumber, protowire.BytesType)
		msgBody = protowire.AppendBytes(msgBody, second)

		raw := protowire.AppendTag(nil, rpcPublishFieldNumber, protowire.BytesType)
		raw = protowire.AppendBytes(raw, msgBody)

		expected := len(raw) - protowire.SizeBytes(len(second))
		assertExactControlLimit(t, raw, expected)
	})

	t.Run("duplicate Message.data with small first and large second exempts only second", func(t *testing.T) {
		first := []byte("small")
		second := bytes.Repeat([]byte("b"), 500)

		var msgBody []byte
		msgBody = protowire.AppendTag(msgBody, msgDataFieldNumber, protowire.BytesType)
		msgBody = protowire.AppendBytes(msgBody, first)
		msgBody = protowire.AppendTag(msgBody, msgDataFieldNumber, protowire.BytesType)
		msgBody = protowire.AppendBytes(msgBody, second)

		raw := protowire.AppendTag(nil, rpcPublishFieldNumber, protowire.BytesType)
		raw = protowire.AppendBytes(raw, msgBody)

		expected := len(raw) - protowire.SizeBytes(len(second))
		assertExactControlLimit(t, raw, expected)
	})

	t.Run("duplicate RPC.partial charges subsequent partial fields in full", func(t *testing.T) {
		p1 := marshalTestMessage(t, &PartialMessagesExtension{
			TopicID:        proto.String("topic"),
			PartialMessage: bytes.Repeat([]byte("1"), 256),
		})
		p2 := marshalTestMessage(t, &PartialMessagesExtension{
			TopicID:        proto.String("topic"),
			PartialMessage: bytes.Repeat([]byte("2"), 128),
		})

		raw := protowire.AppendTag(nil, rpcPartialFieldNumber, protowire.BytesType)
		raw = protowire.AppendBytes(raw, p1)
		raw = protowire.AppendTag(raw, rpcPartialFieldNumber, protowire.BytesType)
		raw = protowire.AppendBytes(raw, p2)

		expected := encodedRawRPCFieldSize(rpcPartialFieldNumber, p2)
		assertExactControlLimit(t, raw, expected)
	})
}

func TestValidateRawRPCControlMessageSizeEdgeCases(t *testing.T) {
	t.Run("empty message and zero or negative limit", func(t *testing.T) {
		if err := ValidateRawRPCControlMessageSize(nil, 0); err != nil {
			t.Fatalf("nil msg with limit 0 failed: %v", err)
		}
		if err := ValidateRawRPCControlMessageSize([]byte{}, 0); err != nil {
			t.Fatalf("empty msg with limit 0 failed: %v", err)
		}
		if err := ValidateRawRPCControlMessageSize(nil, -1); !isControlSizeErr(err) {
			t.Fatalf("nil msg with limit -1: expected control size error, got %v", err)
		}
		if err := ValidateRawRPCControlMessageSize([]byte{}, math.MaxInt); err != nil {
			t.Fatalf("empty msg with MaxInt limit failed: %v", err)
		}
	})

	t.Run("unknown top-level fields with all valid wire types", func(t *testing.T) {
		var raw []byte
		raw = protowire.AppendTag(raw, 50, protowire.VarintType)
		raw = protowire.AppendVarint(raw, 123456)
		raw = protowire.AppendTag(raw, 51, protowire.Fixed64Type)
		raw = protowire.AppendFixed64(raw, 0x0102030405060708)
		raw = protowire.AppendTag(raw, 52, protowire.BytesType)
		raw = protowire.AppendBytes(raw, []byte("opaque"))
		raw = protowire.AppendTag(raw, 53, protowire.StartGroupType)
		raw = protowire.AppendTag(raw, 2, protowire.BytesType) // inside unknown group: not RPC.publish
		raw = protowire.AppendBytes(raw, bytes.Repeat([]byte("g"), 64))
		raw = protowire.AppendTag(raw, 53, protowire.EndGroupType)
		raw = protowire.AppendTag(raw, 54, protowire.Fixed32Type)
		raw = protowire.AppendFixed32(raw, 0x01020304)

		assertExactControlLimit(t, raw, len(raw))
	})

	t.Run("malformed wire encodings are rejected with parse error", func(t *testing.T) {
		cases := []struct {
			name string
			raw  []byte
		}{
			{"truncated tag varint", []byte{0x80}},
			{"zero field number", []byte{0x00, 0x00}},
			{"reserved wire type 6", protowire.AppendVarint(nil, (100<<3)|6)},
			{"reserved wire type 7", protowire.AppendVarint(nil, (100<<3)|7)},
			{"unmatched end group", protowire.AppendTag(nil, 50, protowire.EndGroupType)},
			{"truncated fixed32", append(protowire.AppendTag(nil, 50, protowire.Fixed32Type), 1, 2)},
			{"truncated fixed64", append(protowire.AppendTag(nil, 50, protowire.Fixed64Type), 1, 2, 3, 4)},
			{"truncated bytes", append(protowire.AppendTag(nil, 50, protowire.BytesType), 10, 1, 2)},
			{"unclosed group", protowire.AppendTag(nil, 50, protowire.StartGroupType)},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				err := ValidateRawRPCControlMessageSize(tc.raw, 1<<20)
				if err == nil {
					t.Fatal("expected error for malformed wire input")
				}
				if isControlSizeErr(err) {
					t.Fatalf("expected parse error, got size error: %v", err)
				}
			})
		}
	})
}

func TestValidateRawRPCControlMessageSizeCanonicalMatrix(t *testing.T) {
	expectedControlSize := func(r *RPC) int {
		size := proto.Size(r)
		if r.Partial != nil {
			size -= protowire.SizeTag(rpcPartialFieldNumber) + protowire.SizeBytes(proto.Size(r.Partial))
		}
		for _, m := range r.Publish {
			if m.GetData() != nil {
				size -= protowire.SizeBytes(len(m.Data))
			}
		}
		return size
	}

	for _, dataLen := range []int{-1, 0, 1, 125, 126, 127, 128, 129, 16383, 16384} {
		var data []byte
		if dataLen >= 0 {
			data = make([]byte, dataLen)
		}
		for _, topicWidth := range []int{1, 125, 126, 127, 128} {
			topic := proto.String(strings.Repeat("x", topicWidth))
			for flags := range 32 {
				r := &RPC{Publish: []*Message{{Topic: topic, Data: data}}}
				if flags&1 != 0 {
					r.Subscriptions = []*RPC_SubOpts{{Topicid: topic, Subscribe: proto.Bool(true)}}
				}
				if flags&2 != 0 {
					r.Control = &ControlMessage{Graft: []*ControlGraft{{TopicID: topic}}}
				}
				if flags&4 != 0 {
					r.Partial = &PartialMessagesExtension{TopicID: topic, PartialMessage: data}
				}
				if flags&8 != 0 {
					r.Publish = append(r.Publish, &Message{Topic: topic, Seqno: make([]byte, 8), Data: []byte("ok")})
				}
				if flags&16 != 0 {
					r.TestExtension = &TestExtension{}
				}
				raw := marshalTestMessage(t, r)
				assertExactControlLimit(t, raw, expectedControlSize(r))
			}
		}
	}
}

func FuzzValidateRawRPCControlMessageSize(f *testing.F) {
	f.Add([]byte(nil), 0)
	f.Add([]byte{}, -1)
	f.Add([]byte{}, math.MinInt)
	f.Add([]byte{}, math.MaxInt)
	if b, err := proto.Marshal(&RPC{
		Subscriptions: []*RPC_SubOpts{{Topicid: proto.String("t"), Subscribe: proto.Bool(true)}},
		Publish:       []*Message{{Topic: proto.String("t"), Data: []byte("hello")}},
		Control:       &ControlMessage{Graft: []*ControlGraft{{TopicID: proto.String("t")}}},
		Partial:       &PartialMessagesExtension{TopicID: proto.String("t"), PartialMessage: []byte("part")},
	}); err == nil {
		for _, limit := range []int{-1, 0, 1, 16, 64, 512, 65536, math.MaxInt32, math.MaxInt} {
			f.Add(b, limit)
		}
	}
	mixedWireTypes := protowire.AppendTag(nil, rpcPublishFieldNumber, protowire.VarintType)
	mixedWireTypes = protowire.AppendVarint(mixedWireTypes, 10)
	mixedWireTypes = protowire.AppendTag(mixedWireTypes, rpcPublishFieldNumber, protowire.BytesType)
	mixedWireTypes = protowire.AppendBytes(mixedWireTypes, protowire.AppendBytes(protowire.AppendTag(nil, msgDataFieldNumber, protowire.BytesType), []byte("payload")))
	f.Add(mixedWireTypes, 1024)

	controlTail := appendRawRPCControlField(nil, []byte{0x0a, 0x04, 0x0a, 0x02, 'o', 'k'})

	f.Fuzz(func(t *testing.T, data []byte, limit int) {
		// Invariant 1: negative limits always reject.
		if err := ValidateRawRPCControlMessageSize(data, -1); !isControlSizeErr(err) {
			t.Fatalf("negative limit must return control size error, got %v", err)
		}
		if err := ValidateRawRPCControlMessageSize(data, math.MinInt); !isControlSizeErr(err) {
			t.Fatalf("MinInt limit must return control size error, got %v", err)
		}

		// Exercise the fuzzed limit directly across the full int range.
		limitErr := ValidateRawRPCControlMessageSize(data, limit)

		err := ValidateRawRPCControlMessageSize(data, len(data))
		if err != nil {
			if isControlSizeErr(err) {
				t.Fatalf("control size exceeded total message length %d: %v", len(data), err)
			}
			// Malformed input must stay malformed regardless of any limit.
			if limitErr == nil {
				t.Fatalf("malformed input (err=%v) was accepted at limit=%d", err, limit)
			}
			if err2 := ValidateRawRPCControlMessageSize(data, math.MaxInt); err2 == nil {
				t.Fatalf("input rejected at len(data) (%v) was accepted at MaxInt", err)
			}
			return
		}

		// Binary search for the exact control size S of data (0 <= S <= len(data)).
		lo, hi := 0, len(data)
		for lo < hi {
			mid := lo + (hi-lo)/2
			if ValidateRawRPCControlMessageSize(data, mid) == nil {
				hi = mid
			} else {
				lo = mid + 1
			}
		}
		exact := lo

		// Invariant 2: fuzzed limit agrees with exact threshold across all ints.
		if limit >= exact && limitErr != nil {
			t.Fatalf("limit=%d >= exact=%d should pass, got %v", limit, exact, limitErr)
		}
		if limit < exact && !isControlSizeErr(limitErr) {
			t.Fatalf("limit=%d < exact=%d should fail with control size error, got %v", limit, exact, limitErr)
		}

		// Invariant 3: if proto.Unmarshal decodes data, decoded Subscriptions +
		// Control cannot exceed the measured control size.
		var rpc RPC
		if proto.Unmarshal(data, &rpc) == nil {
			decodedControl := proto.Size(&RPC{
				Subscriptions: rpc.Subscriptions,
				Control:       rpc.Control,
			})
			if decodedControl > exact {
				t.Fatalf("decoded subscriptions+control size %d exceeds validated control size %d", decodedControl, exact)
			}
		}

		// Invariant 4: appending or prepending a valid control field of size C
		// increases the exact control size by C.
		withTail := append(append([]byte(nil), data...), controlTail...)
		wantWithTail := exact + len(controlTail)
		if err := ValidateRawRPCControlMessageSize(withTail, wantWithTail); err != nil {
			t.Fatalf("append control failed at %d: %v", wantWithTail, err)
		}
		if err := ValidateRawRPCControlMessageSize(withTail, wantWithTail-1); !isControlSizeErr(err) {
			t.Fatalf("append control accepted below %d: %v", wantWithTail, err)
		}

		withHead := append(append([]byte(nil), controlTail...), data...)
		if err := ValidateRawRPCControlMessageSize(withHead, wantWithTail); err != nil {
			t.Fatalf("prepend control failed at %d: %v", wantWithTail, err)
		}
		if err := ValidateRawRPCControlMessageSize(withHead, wantWithTail-1); !isControlSizeErr(err) {
			t.Fatalf("prepend control accepted below %d: %v", wantWithTail, err)
		}
	})
}

func TestValidateRawRPCControlMessageSizeZeroAllocs(t *testing.T) {
	msg := marshalTestMessage(t, &RPC{
		Subscriptions: []*RPC_SubOpts{
			{Topicid: proto.String("topic-a"), Subscribe: proto.Bool(true)},
		},
		Publish: []*Message{
			{
				From:      []byte("peer-id"),
				Data:      bytes.Repeat([]byte("x"), 4096),
				Seqno:     []byte{0, 1, 2, 3, 4, 5, 6, 7},
				Topic:     proto.String("topic-a"),
				Signature: bytes.Repeat([]byte("s"), 64),
			},
			{
				Topic: proto.String("topic-b"),
				Data:  bytes.Repeat([]byte("y"), 1024),
			},
		},
		Control: &ControlMessage{
			Graft: []*ControlGraft{{TopicID: proto.String("topic-a")}},
			Ihave: []*ControlIHave{{TopicID: proto.String("topic-a"), MessageIDs: []string{"m1", "m2"}}},
		},
		Partial: &PartialMessagesExtension{
			TopicID:        proto.String("topic-a"),
			PartialMessage: bytes.Repeat([]byte("p"), 512),
		},
	})

	allocs := testing.AllocsPerRun(100, func() {
		if err := ValidateRawRPCControlMessageSize(msg, 1<<20); err != nil {
			t.Fatal(err)
		}
	})
	if allocs != 0 {
		t.Fatalf("expected 0 allocations, got %v", allocs)
	}
}

func BenchmarkValidateRawRPCControlMessageSize(b *testing.B) {
	msg, err := proto.Marshal(&RPC{
		Subscriptions: []*RPC_SubOpts{
			{Topicid: proto.String("topic-a"), Subscribe: proto.Bool(true)},
		},
		Publish: []*Message{
			{
				From:      []byte("peer-id"),
				Data:      bytes.Repeat([]byte("x"), 4096),
				Seqno:     []byte{0, 1, 2, 3, 4, 5, 6, 7},
				Topic:     proto.String("topic-a"),
				Signature: bytes.Repeat([]byte("s"), 64),
			},
		},
		Control: &ControlMessage{
			Graft: []*ControlGraft{{TopicID: proto.String("topic-a")}},
		},
		Partial: &PartialMessagesExtension{
			TopicID:        proto.String("topic-a"),
			PartialMessage: bytes.Repeat([]byte("p"), 512),
		},
	})
	if err != nil {
		b.Fatal(err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		if err := ValidateRawRPCControlMessageSize(msg, 1<<20); err != nil {
			b.Fatal(err)
		}
	}
}

func isControlSizeErr(err error) bool {
	return err != nil && strings.Contains(err.Error(), "rpc control size exceeds max control message size")
}

func isWireTypeErr(err error) bool {
	return err != nil && strings.Contains(err.Error(), "invalid wire type")
}

func assertExactControlLimit(t *testing.T, raw []byte, expected int) {
	t.Helper()
	if err := ValidateRawRPCControlMessageSize(raw, expected); err != nil {
		t.Fatalf("expected acceptance at exact control size %d, got error: %v", expected, err)
	}
	if err := ValidateRawRPCControlMessageSize(raw, expected-1); err == nil {
		t.Fatalf("expected rejection at %d (one byte below exact control size %d)", expected-1, expected)
	} else if !isControlSizeErr(err) {
		t.Fatalf("expected control size error at %d, got: %v", expected-1, err)
	}
}

func marshalTestMessage(t *testing.T, msg proto.Message) []byte {
	t.Helper()

	raw, err := proto.Marshal(msg)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func appendRawRPCControlField(msg []byte, control []byte) []byte {
	msg = protowire.AppendTag(msg, 3, protowire.BytesType)
	return protowire.AppendBytes(msg, control)
}

func appendRawRPCSubscriptionField(msg []byte, subscription []byte) []byte {
	msg = protowire.AppendTag(msg, 1, protowire.BytesType)
	return protowire.AppendBytes(msg, subscription)
}

func encodedRawRPCFieldSize(field protowire.Number, msg []byte) int {
	return protowire.SizeTag(field) + protowire.SizeBytes(len(msg))
}

func encodedRawRPCPublishOverhead(t *testing.T, publish *Message) int {
	t.Helper()

	rawPublish := marshalTestMessage(t, publish)
	dataLen := 0
	if publish.Data != nil {
		dataLen = protowire.SizeBytes(len(publish.Data))
	}
	return encodedRawRPCFieldSize(rpcPublishFieldNumber, rawPublish) - dataLen
}
