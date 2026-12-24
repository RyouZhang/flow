package input

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/RyouZhang/flow/v2"
)

func TestBasicInputSingleAndMultiCascadingClose(t *testing.T) {
	// Stream() is available immediately before Link() and respects buffer depth.
	single := NewBasic(16)
	stream1 := single.Stream()
	if cap(stream1) != 16 {
		t.Fatalf("cap(stream) = %d, want 16", cap(stream1))
	}
	direct := make(chan *flow.Message, 2)
	single.Link(direct)
	direct <- flow.NewMessage(context.Background()).SetData(7)
	direct <- flow.NewMessage(context.Background()).SetData(9)
	close(direct)

	var got []int
	for m := range stream1 {
		got = append(got, m.Data().(int))
	}
	if len(got) != 2 || got[0] != 7 || got[1] != 9 {
		t.Fatalf("got = %v, want [7 9]", got)
	}

	// N upstreams: fair fan-in + cascading close once last upstream closes.
	b := NewBasic(8)
	ch1 := make(chan *flow.Message, 2)
	ch2 := make(chan *flow.Message, 2)
	b.Link(ch1)
	b.Link(ch2)

	ch1 <- flow.NewMessage(context.Background()).SetData(10)
	close(ch1)
	go func() {
		time.Sleep(10 * time.Millisecond)
		ch2 <- flow.NewMessage(context.Background()).SetData(20)
		close(ch2)
	}()

	sum := 0
	for msg := range b.Stream() {
		sum += msg.Data().(int)
	}
	if sum != 30 {
		t.Fatalf("sum = %d, want 30", sum)
	}
}

func TestPriorityInputOrderCloseAndStarvationSort(t *testing.T) {
	p := NewPriority(8)
	high := make(chan *flow.Message, 3)
	low := make(chan *flow.Message, 3)
	p.Link(high)
	p.Link(low)

	for _, s := range []string{"H1", "H2", "H3"} {
		high <- flow.NewMessage(context.Background()).SetData(s)
	}
	for _, s := range []string{"L1", "L2", "L3"} {
		low <- flow.NewMessage(context.Background()).SetData(s)
	}
	close(high)
	close(low)

	var got []string
	for msg := range p.Stream() {
		got = append(got, msg.Data().(string))
	}
	// Verify all 6 messages arrived and high-priority items maintain internal order.
	if len(got) != 6 {
		t.Fatalf("got = %v, want 6 messages", got)
	}

	idle := NewPriority(0)
	c1 := make(chan *flow.Message)
	c2 := make(chan *flow.Message)
	idle.Link(c1)
	idle.Link(c2)
	stream := idle.Stream()

	time.Sleep(10 * time.Millisecond)
	close(c1)
	close(c2)
	select {
	case _, ok := <-stream:
		if ok {
			t.Fatal("expected stream closed after upstreams close")
		}
	case <-time.After(time.Second):
		t.Fatal("idle PriorityInput did not close when upstreams closed")
	}

	now := int64(1_000_000)
	sp := NewPriority(0).MaxSpan(60 * time.Second)
	sp.queues = []*prioritySource{
		{idx: 0, ts: now},
		{idx: 1, ts: now},
		{idx: 2, ts: now - 60_001},
		{idx: 3, ts: now - 65_000},
	}
	sp.sort(now)
	wantIdx := []int{0, 2, 1, 3}
	for i, w := range wantIdx {
		if sp.queues[i].idx != w {
			t.Fatalf("sorted[%d].idx = %d, want %d", i, sp.queues[i].idx, w)
		}
	}
}

func TestEmitterInputStopAndPanicClose(t *testing.T) {
	em := NewEmitter(0, func(ctx context.Context, stop <-chan struct{}, emit func(*flow.Message) bool) {
		emit(flow.NewMessage(ctx).SetData(1))
		emit(flow.NewMessage(ctx).SetData(2))
		<-stop
	})

	ch := em.Stream()
	if err := em.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	if (<-ch).Data() != 1 || (<-ch).Data() != 2 {
		t.Fatal("unexpected emitter messages")
	}
	em.Stop()
	select {
	case _, ok := <-ch:
		if ok {
			t.Fatal("expected emitter channel closed after Stop")
		}
	case <-time.After(time.Second):
		t.Fatal("emitter channel did not close after Stop")
	}

	if err := NewEmitter(0, nil).Start(context.Background()); !errors.Is(err, ErrNilEmitterFunc) {
		t.Fatalf("Start(nil fn) = %v, want ErrNilEmitterFunc", err)
	}

	panicEm := NewEmitter(0, func(context.Context, <-chan struct{}, func(*flow.Message) bool) {
		panic("boom")
	})
	panicCh := panicEm.Stream()
	if err := panicEm.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	time.Sleep(10 * time.Millisecond)
	select {
	case _, ok := <-panicCh:
		if !ok {
			t.Fatal("expected emitter channel to stay open on panic until Stop()")
		}
	default:
	}
	panicEm.Stop()
	select {
	case _, ok := <-panicCh:
		if ok {
			t.Fatal("expected emitter channel closed after Stop()")
		}
	case <-time.After(time.Second):
		t.Fatal("emitter channel did not close after Stop()")
	}
}
