package flow

import (
	"context"
	"math"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestBaseBrickConnectAndNilSafe(t *testing.T) {
	var (
		mu       sync.Mutex
		got      []int
		errCount atomic.Int32
	)

	in := NewInputBrick("in", func(out chan<- *Message, _ chan<- error, _ <-chan bool) {
		for _, v := range []int{1, 2, 3, 4} {
			out <- NewMessage(context.Background()).SetData(v)
		}
	}, 8)

	base := NewBaseBrick("base", func(msg *Message) (*Message, error) {
		v := msg.Data().(int)
		switch v {
		case 2:
			return nil, nil
		case 3:
			panic("base-boom")
		default:
			return NewMessage(msg.Context()).SetData(v * 10), nil
		}
	}, 8)

	out := NewOutputBrick("out", func(msg *Message) error {
		mu.Lock()
		got = append(got, msg.Data().(int))
		mu.Unlock()
		return nil
	}, nil)

	board := NewBoard("base-test")
	board.SetErrHandler(func(_ string, _ error) {
		errCount.Add(1)
	})
	board.Add(in, base, out)
	board.Connect("in", "base")
	board.Connect("base", "out")

	board.Start()
	time.Sleep(30 * time.Millisecond)
	board.Stop()

	if errCount.Load() != 1 {
		t.Fatalf("errCount = %d, want 1", errCount.Load())
	}
	if len(got) != 2 || got[0] != 10 || got[1] != 40 {
		t.Fatalf("got = %v, want [10 40]", got)
	}
}

func TestReduceBrickMappingPanicAndNilReduce(t *testing.T) {
	var (
		mu       sync.Mutex
		got      []int
		errCount atomic.Int32
	)

	in := NewInputBrick("in", func(out chan<- *Message, _ chan<- error, _ <-chan bool) {
		out <- NewMessage(context.Background()).SetData("panic")
		out <- NewMessage(context.Background()).SetData("drop")
		out <- NewMessage(context.Background()).SetData("ok1")
		out <- NewMessage(context.Background()).SetData("ok2")
	}, 8)

	reduce := NewReduceBrick("reduce", 100,
		func(msg *Message) string {
			s := msg.Data().(string)
			if s == "panic" {
				panic("mapping-boom")
			}
			if s == "drop" {
				return "drop"
			}
			return "ok"
		},
		func(msgs ...*Message) (*Message, error) {
			if msgs[0].Data().(string) == "drop" {
				return nil, nil
			}
			return NewMessage(context.Background()).SetData(len(msgs)), nil
		}, 8)

	out := NewOutputBrick("out", func(msg *Message) error {
		mu.Lock()
		got = append(got, msg.Data().(int))
		mu.Unlock()
		return nil
	}, nil)

	board := NewBoard("reduce-test")
	board.SetErrHandler(func(_ string, _ error) {
		errCount.Add(1)
	})
	board.Add(in, reduce, out)
	board.Connect("in", "reduce")
	board.Connect("reduce", "out")

	board.Start()
	time.Sleep(30 * time.Millisecond)
	board.Stop()

	if errCount.Load() != 1 {
		t.Fatalf("errCount = %d, want 1", errCount.Load())
	}
	if len(got) != 1 || got[0] != 2 {
		t.Fatalf("got = %v, want [2]", got)
	}
}

func TestSplitBrickDeepCopyPanicAndCloseErrQueue(t *testing.T) {
	var (
		gotA     atomic.Int32
		gotB     atomic.Int32
		errCount atomic.Int32
	)

	in := NewInputBrick("in", func(out chan<- *Message, _ chan<- error, _ <-chan bool) {
		out <- NewMessage(context.Background()).SetData("panic")
		out <- NewMessage(context.Background()).SetData("ok")
	}, 8)

	split := NewSplitBrick("split", func(msg *Message) (*Message, error) {
		if msg.Data().(string) == "panic" {
			panic("copy-boom")
		}
		return NewMessage(msg.Context()).SetData(msg.Data()), nil
	}, 8)

	outA := NewOutputBrick("outA", func(_ *Message) error {
		gotA.Add(1)
		return nil
	}, nil)
	outB := NewOutputBrick("outB", func(_ *Message) error {
		gotB.Add(1)
		return nil
	}, nil)

	board := NewBoard("split-test")
	board.SetErrHandler(func(_ string, _ error) {
		errCount.Add(1)
	})
	board.Add(in, split, outA, outB)
	board.Connect("in", "split")
	board.Connect("split", "outA")
	board.Connect("split", "outB")

	board.Start()
	time.Sleep(30 * time.Millisecond)
	board.Stop()

	if errCount.Load() != 1 {
		t.Fatalf("errCount = %d, want 1", errCount.Load())
	}
	if gotA.Load() != 1 || gotB.Load() != 1 {
		t.Fatalf("gotA=%d gotB=%d, want 1, 1", gotA.Load(), gotB.Load())
	}

	// Verify errQueue is closed after stop.
	select {
	case _, ok := <-split.Errors():
		if ok {
			t.Fatal("expected split errQueue to be closed")
		}
	case <-time.After(time.Second):
		t.Fatal("split errQueue was not closed")
	}
}

func TestParallelBrickNegativeAndPanicHash(t *testing.T) {
	var (
		got      atomic.Int32
		errCount atomic.Int32
	)

	in := NewInputBrick("in", func(out chan<- *Message, _ chan<- error, _ <-chan bool) {
		for _, v := range []int{-1, -100, math.MinInt, 0, 5, 999} {
			out <- NewMessage(context.Background()).SetData(v)
		}
	}, 8)

	parallel := NewParallelBrick("parallel",
		func(msg *Message) int {
			v := msg.Data().(int)
			if v == 999 {
				panic("hash-boom")
			}
			return v
		},
		func(msg *Message, out chan<- *Message) error {
			out <- msg
			return nil
		}, 3, 8)

	out := NewOutputBrick("out", func(_ *Message) error {
		got.Add(1)
		return nil
	}, nil)

	board := NewBoard("parallel-test")
	board.SetErrHandler(func(_ string, _ error) {
		errCount.Add(1)
	})
	board.Add(in, parallel, out)
	board.Connect("in", "parallel")
	board.Connect("parallel", "out")

	board.Start()
	time.Sleep(30 * time.Millisecond)
	board.Stop()

	if errCount.Load() != 1 {
		t.Fatalf("errCount = %d, want 1", errCount.Load())
	}
	if got.Load() != 5 {
		t.Fatalf("got = %d, want 5", got.Load())
	}
}

func TestInputBrickStopLifecycleAndPanicRecovery(t *testing.T) {
	// Case 1: Stop before Start and repeated Stop must not deadlock or panic.
	inNoStart := NewInputBrick("in-nostart", func(out chan<- *Message, _ chan<- error, shutdown <-chan bool) {
		<-shutdown
	}, 4)
	board1 := NewBoard("stop-before-start")
	board1.Add(inNoStart)
	done1 := make(chan struct{})
	go func() {
		board1.Stop()
		board1.Stop()
		close(done1)
	}()
	select {
	case <-done1:
	case <-time.After(time.Second):
		t.Fatal("Stop before Start deadlocked")
	}

	// Case 2: Panic once, recover and emit message, then stop cleanly.
	var (
		runs     atomic.Int32
		received atomic.Int32
		errCount atomic.Int32
		emitted  = make(chan struct{})
	)
	in := NewInputBrick("in", func(out chan<- *Message, _ chan<- error, shutdown <-chan bool) {
		if runs.Add(1) == 1 {
			panic("transient-boom")
		}
		out <- NewMessage(context.Background()).SetData("recovered")
		close(emitted)
		<-shutdown
	}, 4)
	out := NewOutputBrick("out", func(_ *Message) error {
		received.Add(1)
		return nil
	}, nil)

	board2 := NewBoard("input-recover")
	board2.SetErrHandler(func(_ string, _ error) {
		errCount.Add(1)
	})
	board2.Add(in, out)
	board2.Connect("in", "out")
	board2.Start()

	select {
	case <-emitted:
	case <-time.After(time.Second):
		t.Fatal("InputBrick did not recover after panic")
	}

	done2 := make(chan struct{})
	go func() {
		board2.Stop()
		close(done2)
	}()
	select {
	case <-done2:
	case <-time.After(time.Second):
		t.Fatal("Board.Stop deadlocked")
	}

	if errCount.Load() != 1 {
		t.Fatalf("errCount = %d, want 1", errCount.Load())
	}
	if received.Load() != 1 {
		t.Fatalf("received = %d, want 1", received.Load())
	}
}

func TestPriorityBrickOrderShutdownAndStarvationSort(t *testing.T) {
	// 1. Verify strict weak ordering & starvation boost in sortPriorityQueues.
	now := int64(1_000_000)
	qs := []*mQueue{
		{idx: 0, ts: now},
		{idx: 1, ts: now},
		{idx: 2, ts: now - maxSpan - 1},
		{idx: 3, ts: now - maxSpan - 100},
	}
	sortPriorityQueues(qs, now)
	// Scores: idx0=0, idx1=1, idx2=0, idx3=1 -> tie-break by idx: [0, 2, 1, 3]
	wantOrder := []int{0, 2, 1, 3}
	for i, want := range wantOrder {
		if qs[i].idx != want {
			t.Fatalf("sorted[%d].idx = %d, want %d (full=%v)", i, qs[i].idx, want, qs)
		}
	}

	// 2. Priority ordering + graceful shutdown with in-flight workers (no send on closed channel).
	var (
		mu       sync.Mutex
		got      []string
		errCount atomic.Int32
	)

	highCh := make(chan *Message, 4)
	lowCh := make(chan *Message, 4)
	for _, label := range []string{"H1", "H2", "H3"} {
		highCh <- NewMessage(context.Background()).SetData(label)
	}
	for _, label := range []string{"L1", "L2", "L3"} {
		lowCh <- NewMessage(context.Background()).SetData(label)
	}
	close(highCh)
	close(lowCh)

	var wg sync.WaitGroup
	wg.Add(2)

	pb := NewPriorityBrick("prio", func(msg *Message, out chan<- *Message) error {
		time.Sleep(5 * time.Millisecond)
		out <- msg
		return nil
	}, 1, 8)
	pb.AddLifeCycle(&wg)
	pb.setManaged()
	pb.Linked(highCh)
	pb.Linked(lowCh)

	out := NewOutputBrick("out", func(msg *Message) error {
		mu.Lock()
		got = append(got, msg.Data().(string))
		mu.Unlock()
		return nil
	}, nil)
	out.AddLifeCycle(&wg)
	out.Linked(pb.Output())

	go func() {
		for range pb.Errors() {
			errCount.Add(1)
		}
	}()
	go func() {
		for range out.Errors() {
			errCount.Add(1)
		}
	}()

	pb.start()
	wg.Wait()

	if errCount.Load() != 0 {
		t.Fatalf("errCount = %d, want 0", errCount.Load())
	}
	want := []string{"H1", "H2", "H3", "L1", "L2", "L3"}
	if len(got) != len(want) {
		t.Fatalf("got = %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("got = %v, want %v", got, want)
		}
	}

	// 3. Full Board integration with PriorityBrick + RouteConnect + default Connect.
	var (
		routed  atomic.Int32
		defOut  atomic.Int32
	)
	inFast := NewInputBrick("in-fast", func(out chan<- *Message, _ chan<- error, _ <-chan bool) {
		out <- NewMessage(context.Background()).SetData("route")
	}, 4)
	inSlow := NewInputBrick("in-slow", func(out chan<- *Message, _ chan<- error, _ <-chan bool) {
		time.Sleep(15 * time.Millisecond)
		out <- NewMessage(context.Background()).SetData("default")
	}, 4)
	prio2 := NewPriorityBrick("prio2", func(msg *Message, out chan<- *Message) error {
		time.Sleep(5 * time.Millisecond)
		out <- msg
		return nil
	}, 4, 4)
	outRoute := NewOutputBrick("out-route", func(_ *Message) error {
		routed.Add(1)
		return nil
	}, nil)
	outDef := NewOutputBrick("out-def", func(_ *Message) error {
		defOut.Add(1)
		return nil
	}, nil)

	board := NewBoard("prio-board")
	board.Add(inFast, inSlow, prio2, outRoute, outDef)
	board.Connect("in-fast", "prio2")
	board.Connect("in-slow", "prio2")
	board.RouteConnect("prio2", "out-route", func(m *Message) bool {
		return m.Data().(string) == "route"
	})
	board.Connect("prio2", "out-def")

	board.Start()
	time.Sleep(40 * time.Millisecond)
	board.Stop()

	if routed.Load() != 1 || defOut.Load() != 1 {
		t.Fatalf("routed=%d defOut=%d, want 1, 1", routed.Load(), defOut.Load())
	}
}

func TestMultiInputMergeLogicParallelNoRace(t *testing.T) {
	var (
		mergeOut    atomic.Int32
		logicRoute  atomic.Int32
		logicDef    atomic.Int32
		parallelOut atomic.Int32
	)

	// One upstream exits immediately, another sends after a delay:
	// verifies no WaitGroup reuse panic or premature channel close.
	inFast1 := NewInputBrick("f1", func(out chan<- *Message, _ chan<- error, _ <-chan bool) {
		out <- NewMessage(context.Background()).SetData(1)
	}, 4)
	inSlow1 := NewInputBrick("s1", func(out chan<- *Message, _ chan<- error, _ <-chan bool) {
		time.Sleep(15 * time.Millisecond)
		out <- NewMessage(context.Background()).SetData(2)
	}, 4)

	merge := NewMergeBrick("merge", 4)
	outMerge := NewOutputBrick("out-merge", func(_ *Message) error {
		mergeOut.Add(1)
		return nil
	}, nil)

	inFast2 := NewInputBrick("f2", func(out chan<- *Message, _ chan<- error, _ <-chan bool) {
		out <- NewMessage(context.Background()).SetData(1)
	}, 4)
	inSlow2 := NewInputBrick("s2", func(out chan<- *Message, _ chan<- error, _ <-chan bool) {
		time.Sleep(15 * time.Millisecond)
		out <- NewMessage(context.Background()).SetData(2)
	}, 4)

	logic := NewLogicBrick("logic", func(msg *Message, out chan<- *Message) error {
		out <- msg
		return nil
	}, 2, 4)
	outLogicR := NewOutputBrick("out-lr", func(_ *Message) error {
		logicRoute.Add(1)
		return nil
	}, nil)
	outLogicD := NewOutputBrick("out-ld", func(_ *Message) error {
		logicDef.Add(1)
		return nil
	}, nil)

	inFast3 := NewInputBrick("f3", func(out chan<- *Message, _ chan<- error, _ <-chan bool) {
		out <- NewMessage(context.Background()).SetData(-3)
	}, 4)
	inSlow3 := NewInputBrick("s3", func(out chan<- *Message, _ chan<- error, _ <-chan bool) {
		time.Sleep(15 * time.Millisecond)
		out <- NewMessage(context.Background()).SetData(4)
	}, 4)

	parallel := NewParallelBrick("parallel",
		func(msg *Message) int { return msg.Data().(int) },
		func(msg *Message, out chan<- *Message) error {
			out <- msg
			return nil
		}, 2, 4)
	outPar := NewOutputBrick("out-par", func(_ *Message) error {
		parallelOut.Add(1)
		return nil
	}, nil)

	board := NewBoard("multi-in")
	board.Add(
		inFast1, inSlow1, merge, outMerge,
		inFast2, inSlow2, logic, outLogicR, outLogicD,
		inFast3, inSlow3, parallel, outPar,
	)
	board.Connect("f1", "merge")
	board.Connect("s1", "merge")
	board.Connect("merge", "out-merge")

	board.Connect("f2", "logic")
	board.Connect("s2", "logic")
	board.RouteConnect("logic", "out-lr", func(m *Message) bool { return m.Data().(int) == 1 })
	board.Connect("logic", "out-ld")

	board.Connect("f3", "parallel")
	board.Connect("s3", "parallel")
	board.Connect("parallel", "out-par")

	board.Start()
	time.Sleep(40 * time.Millisecond)
	board.Stop()

	if mergeOut.Load() != 2 {
		t.Fatalf("mergeOut = %d, want 2", mergeOut.Load())
	}
	if logicRoute.Load() != 1 || logicDef.Load() != 1 {
		t.Fatalf("logicRoute=%d logicDef=%d, want 1, 1", logicRoute.Load(), logicDef.Load())
	}
	if parallelOut.Load() != 2 {
		t.Fatalf("parallelOut = %d, want 2", parallelOut.Load())
	}
}
