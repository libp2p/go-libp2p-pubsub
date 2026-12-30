package pubsub

import (
	"context"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	pb "github.com/libp2p/go-libp2p-pubsub/pb"
)

func TestNewRpcQueue(t *testing.T) {
	synctestTest(t, func(t *testing.T) {
		maxSize := 32
		q := newRpcQueue(maxSize)
		if q.maxSize != maxSize {
			t.Fatalf("rpc queue has wrong max size, expected %d but got %d", maxSize, q.maxSize)
		}
		if q.dataAvailable.L != &q.queueMu {
			t.Fatalf("the dataAvailable field of rpc queue has an incorrect mutex")
		}
		if q.spaceAvailable.L != &q.queueMu {
			t.Fatalf("the spaceAvailable field of rpc queue has an incorrect mutex")
		}
	})
}

func TestRpcQueueUrgentPush(t *testing.T) {
	synctestTest(t, func(t *testing.T) {
		maxSize := 32
		q := newRpcQueue(maxSize)

		rpc1 := &RPC{}
		rpc2 := &RPC{}
		rpc3 := &RPC{}
		rpc4 := &RPC{}
		q.Push(rpc1, true)
		q.UrgentPush(rpc2, true)
		q.Push(rpc3, true)
		q.UrgentPush(rpc4, true)
		pop1, err := q.Pop(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		pop2, err := q.Pop(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		pop3, err := q.Pop(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		pop4, err := q.Pop(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if pop1 != rpc2 {
			t.Fatalf("get wrong item from rpc queue Pop")
		}
		if pop2 != rpc4 {
			t.Fatalf("get wrong item from rpc queue Pop")
		}
		if pop3 != rpc1 {
			t.Fatalf("get wrong item from rpc queue Pop")
		}
		if pop4 != rpc3 {
			t.Fatalf("get wrong item from rpc queue Pop")
		}
	})
}

func TestRpcQueuePushThenPop(t *testing.T) {
	synctestTest(t, func(t *testing.T) {
		maxSize := 32
		q := newRpcQueue(maxSize)

		rpc1 := &RPC{}
		rpc2 := &RPC{}
		q.Push(rpc1, true)
		q.Push(rpc2, true)
		pop1, err := q.Pop(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		pop2, err := q.Pop(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if pop1 != rpc1 {
			t.Fatalf("get wrong item from rpc queue Pop")
		}
		if pop2 != rpc2 {
			t.Fatalf("get wrong item from rpc queue Pop")
		}
	})
}

func TestRpcQueuePopThenPush(t *testing.T) {
	synctestTest(t, func(t *testing.T) {
		maxSize := 32
		q := newRpcQueue(maxSize)

		rpc1 := &RPC{}
		rpc2 := &RPC{}
		go func() {
			// Wait to make sure the main goroutine is blocked.
			time.Sleep(1 * time.Millisecond)
			q.Push(rpc1, true)
			q.Push(rpc2, true)
		}()
		pop1, err := q.Pop(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		pop2, err := q.Pop(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if pop1 != rpc1 {
			t.Fatalf("get wrong item from rpc queue Pop")
		}
		if pop2 != rpc2 {
			t.Fatalf("get wrong item from rpc queue Pop")
		}
	})
}

func TestRpcQueueBlockPushWhenFull(t *testing.T) {
	synctestTest(t, func(t *testing.T) {
		maxSize := 1
		q := newRpcQueue(maxSize)

		finished := make(chan struct{})
		q.Push(&RPC{}, true)
		go func() {
			defer func() { recover() }() // recover from close
			q.Push(&RPC{}, true)
			finished <- struct{}{}
		}()
		// Wait to make sure the goroutine is blocked.
		time.Sleep(1 * time.Millisecond)
		select {
		case <-finished:
			t.Fatalf("blocking rpc queue Push is not blocked when it is full")
		default:
		}
		// Unblock the goroutine so synctest can exit cleanly
		q.Close()
	})
}

func TestRpcQueueNonblockPushWhenFull(t *testing.T) {
	synctestTest(t, func(t *testing.T) {
		maxSize := 1
		q := newRpcQueue(maxSize)

		q.Push(&RPC{}, true)
		err := q.Push(&RPC{}, false)
		if err != ErrQueueFull {
			t.Fatalf("non-blocking rpc queue Push returns wrong error when it is full")
		}
	})
}

func TestRpcQueuePushAfterClose(t *testing.T) {
	synctestTest(t, func(t *testing.T) {
		maxSize := 32
		q := newRpcQueue(maxSize)
		q.Close()

		defer func() {
			if r := recover(); r == nil {
				t.Fatalf("rpc queue Push does not panick after closed")
			}
		}()
		q.Push(&RPC{}, true)
	})
}

func TestRpcQueuePopAfterClose(t *testing.T) {
	synctestTest(t, func(t *testing.T) {
		maxSize := 32
		q := newRpcQueue(maxSize)
		q.Close()
		_, err := q.Pop(context.Background())
		if err != ErrQueueClosed {
			t.Fatalf("rpc queue Pop returns wrong error after closed")
		}
	})
}

func TestRpcQueueCloseWhilePush(t *testing.T) {
	synctestTest(t, func(t *testing.T) {
		maxSize := 1
		q := newRpcQueue(maxSize)
		q.Push(&RPC{}, true)

		defer func() {
			if r := recover(); r == nil {
				t.Fatalf("rpc queue Push does not panick when it's closed on the fly")
			}
		}()

		go func() {
			// Wait to make sure the main goroutine is blocked.
			time.Sleep(1 * time.Millisecond)
			q.Close()
		}()
		q.Push(&RPC{}, true)
	})
}

func TestRpcQueueCloseWhilePop(t *testing.T) {
	synctestTest(t, func(t *testing.T) {
		maxSize := 32
		q := newRpcQueue(maxSize)
		go func() {
			// Wait to make sure the main goroutine is blocked.
			time.Sleep(1 * time.Millisecond)
			q.Close()
		}()
		_, err := q.Pop(context.Background())
		if err != ErrQueueClosed {
			t.Fatalf("rpc queue Pop returns wrong error when it's closed on the fly")
		}
	})
}

func TestRpcQueuePushWhenFullThenPop(t *testing.T) {
	synctestTest(t, func(t *testing.T) {
		maxSize := 1
		q := newRpcQueue(maxSize)

		q.Push(&RPC{}, true)
		go func() {
			// Wait to make sure the main goroutine is blocked.
			time.Sleep(1 * time.Millisecond)
			q.Pop(context.Background())
		}()
		q.Push(&RPC{}, true)
	})
}

func TestRpcQueueCancelPop(t *testing.T) {
	synctestTest(t, func(t *testing.T) {
		maxSize := 32
		q := newRpcQueue(maxSize)
		ctx, cancel := context.WithCancel(context.Background())
		go func() {
			// Wait to make sure the main goroutine is blocked.
			time.Sleep(1 * time.Millisecond)
			cancel()
		}()
		_, err := q.Pop(ctx)
		if err != ErrQueueCancelled {
			t.Fatalf("rpc queue Pop returns wrong error when it's cancelled")
		}
	})
}

// queuedRequests returns the message IDs that the RPCs in the queue request, in their order.
func queuedRequests(q *rpcQueue) (mids []string) {
	q.queueMu.Lock()
	defer q.queueMu.Unlock()
	for _, rpc := range q.queue.normal {
		for _, iwant := range rpc.GetControl().GetIwant() {
			mids = append(mids, iwant.GetMessageIDs()...)
		}
	}
	return mids
}

func TestRpcQueueWithdraw(t *testing.T) {
	synctestTest(t, func(t *testing.T) {
		request := func(mids ...string) *RPC {
			return rpcWithControl(nil, nil, []*pb.ControlIWant{{MessageIDs: mids}}, nil, nil, nil)
		}
		topic := "test"
		message := rpcWithControl([]*pb.Message{{Topic: &topic, Data: []byte("a")}}, nil, nil, nil, nil, nil)
		some := request("a", "b", "c")
		mixed := request("a")
		mixed.Publish = message.Publish
		q := newRpcQueue(5)
		for _, rpc := range []*RPC{message, request("a"), some, mixed, request("d")} {
			if err := q.Push(rpc, false); err != nil {
				t.Fatal(err)
			}
		}
		pushed := false
		go func() {
			pushed = q.Push(request("e"), true) == nil // waits for space
		}()
		synctest.Wait()

		var withdrawn []string
		for _, rpc := range q.withdraw(map[string]struct{}{"a": {}, "c": {}, "x": {}}) {
			withdrawn = append(withdrawn, rpc.Control.Iwant[0].MessageIDs...)
		}
		if expected := []string{"a", "a", "c"}; !slices.Equal(withdrawn, expected) {
			t.Errorf("expected to withdraw %v, got %v", expected, withdrawn)
		}
		synctest.Wait()
		if !pushed {
			t.Error("expected the waiting push to get the free space")
		}
		if left, expected := queuedRequests(q), []string{"b", "a", "d", "e"}; !slices.Equal(left, expected) {
			t.Errorf("expected the requests for %v to stay, got %v", expected, left)
		}
		if n := q.queue.Len(); n != 5 {
			t.Errorf("expected 5 RPCs in the queue, got %d", n)
		}
		if q.queue.normal[2] != mixed {
			t.Error("expected the RPC with a message and a request to stay")
		}
		if rpc, err := q.Pop(context.Background()); err != nil || rpc != message {
			t.Errorf("expected the message to stay first, got %v, error %v", rpc, err)
		}
		if mids := some.Control.Iwant[0].MessageIDs; !slices.Equal(mids, []string{"a", "b", "c"}) {
			t.Errorf("expected the RPC itself to stay as it was, got requests for %v", mids)
		}
	})
}
