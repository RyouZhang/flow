package logic_test

import (
	"context"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/RyouZhang/flow/v2"
	"github.com/RyouZhang/flow/v2/input"
	"github.com/RyouZhang/flow/v2/logic"
	"github.com/RyouZhang/flow/v2/output"
)

func TestBasicPassConcurrentAndSink(t *testing.T) {
	var (
		mu       sync.Mutex
		got      []int
		errCount atomic.Int32
		done     = make(chan struct{})
	)

	src := flow.NewBrick("src").
		Input(input.NewEmitter(16, func(ctx context.Context, stop <-chan struct{}, emit func(*flow.Message) bool) {
			emit(flow.NewMessage(ctx).SetData(1))
			emit(flow.NewMessage(ctx).SetData("bad-type"))
			emit(flow.NewMessage(ctx).SetData(-1))
			emit(flow.NewMessage(ctx).SetData(2))
			emit(flow.NewMessage(ctx).SetData(3))
			close(done)
			<-stop
		})).
		Logic(logic.NewBasic(nil)). // nil fn = pass-through
		Output(output.NewFork(16))

	double := flow.NewBrick("double").
		Input(input.NewBasic(16)).
		Logic(logic.NewBasic(func(msg *flow.Message, emit func(*flow.Message) error) error {
			v, ok := flow.Data[int](msg)
			if !ok {
				return flow.ErrTypeMismatch
			}
			if v < 0 {
				panic("neg-boom")
			}
			return emit(msg.SetData(v * 10))
		}).Concurrency(3)).
		Output(output.NewFork(16)).
		OnError(func(err error) { errCount.Add(1) })

	sink := flow.NewBrick("sink").
		Input(input.NewBasic(16)).
		Logic(logic.NewBasic(func(msg *flow.Message, _ func(*flow.Message) error) error {
			v, _ := flow.Data[int](msg)
			mu.Lock()
			got = append(got, v)
			mu.Unlock()
			return nil
		}).Concurrency(2))

	bd := flow.NewBoard("basic-e2e")
	if err := bd.Add(src, double, sink); err != nil {
		t.Fatal(err)
	}
	if err := bd.Connect("src", "double"); err != nil {
		t.Fatal(err)
	}
	if err := bd.Connect("double", "sink"); err != nil {
		t.Fatal(err)
	}

	if err := bd.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	<-done
	if err := bd.Stop(context.Background()); err != nil {
		t.Fatal(err)
	}

	slices.Sort(got)
	want := []int{10, 20, 30}
	if !slices.Equal(got, want) {
		t.Fatalf("got = %v, want %v", got, want)
	}
	if errCount.Load() != 2 {
		t.Fatalf("errCount = %d, want 2 (1 type mismatch + 1 panic)", errCount.Load())
	}
}

func TestBasicSplitAndFilter(t *testing.T) {
	var (
		mu   sync.Mutex
		got  []int
		done = make(chan struct{})
	)

	src := flow.NewBrick("src").
		Input(input.NewEmitter(16, func(ctx context.Context, stop <-chan struct{}, emit func(*flow.Message) bool) {
			for _, v := range []int{0, 1, 2, 3} {
				emit(flow.NewMessage(ctx).SetData(v))
			}
			close(done)
			<-stop
		})).
		Logic(logic.NewBasic(func(msg *flow.Message, emit func(*flow.Message) error) error {
			v, _ := flow.Data[int](msg)
			if v == 0 {
				return nil // 1 -> 0 filter
			}
			for range v { // 1 -> N split
				if err := emit(flow.NewMessage(msg.Context()).SetData(v)); err != nil {
					return err
				}
			}
			return nil
		})).
		Output(output.NewFork(16))

	sink := flow.NewBrick("sink").
		Input(input.NewBasic(16)).
		Logic(logic.NewBasic(func(msg *flow.Message, _ func(*flow.Message) error) error {
			v, _ := flow.Data[int](msg)
			mu.Lock()
			got = append(got, v)
			mu.Unlock()
			return nil
		}))

	bd := flow.NewBoard("split")
	_ = bd.Add(src, sink)
	_ = bd.Connect("src", "sink")
	if err := bd.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	<-done
	if err := bd.Stop(context.Background()); err != nil {
		t.Fatal(err)
	}

	want := []int{1, 2, 2, 3, 3, 3}
	if !slices.Equal(got, want) {
		t.Fatalf("got = %v, want %v", got, want)
	}
}

func TestShardPerKeyOrder(t *testing.T) {
	type orderEvent struct {
		UserID int
		Seq    int
	}

	var (
		mu      sync.Mutex
		perUser = make(map[int][]int)
		done    = make(chan struct{})
	)

	users := []int{-2, 0, 1, 7}
	src := flow.NewBrick("src").
		Input(input.NewEmitter(64, func(ctx context.Context, stop <-chan struct{}, emit func(*flow.Message) bool) {
			for seq := 1; seq <= 20; seq++ {
				for _, u := range users {
					emit(flow.NewMessage(ctx).SetData(orderEvent{UserID: u, Seq: seq}))
				}
			}
			close(done)
			<-stop
		})).
		Logic(logic.NewShard(
			func(msg *flow.Message) int {
				e, _ := flow.Data[orderEvent](msg)
				return e.UserID
			},
			func(msg *flow.Message, emit func(*flow.Message) error) error {
				e, _ := flow.Data[orderEvent](msg)
				mu.Lock()
				perUser[e.UserID] = append(perUser[e.UserID], e.Seq)
				mu.Unlock()
				return emit(msg)
			},
		).Concurrency(4)).
		Output(output.NewFork(64))

	sink := flow.NewBrick("sink").
		Input(input.NewBasic(64)).
		Logic(logic.NewBasic(nil))

	bd := flow.NewBoard("shard")
	_ = bd.Add(src, sink)
	_ = bd.Connect("src", "sink")
	if err := bd.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	<-done
	if err := bd.Stop(context.Background()); err != nil {
		t.Fatal(err)
	}

	for _, u := range users {
		seqs := perUser[u]
		if len(seqs) != 20 {
			t.Fatalf("user %d got %d events, want 20", u, len(seqs))
		}
		for i, s := range seqs {
			if s != i+1 {
				t.Fatalf("user %d out of order: %v", u, seqs)
			}
		}
	}
}

func TestShardNoHeadOfLineBlocking(t *testing.T) {
	unblockSlow := make(chan struct{})
	fastDone := make(chan struct{})
	emitted := make(chan struct{})

	src := flow.NewBrick("src").
		Input(input.NewEmitter(16, func(ctx context.Context, stop <-chan struct{}, emit func(*flow.Message) bool) {
			// Push 10 slow messages to shard 0, then 1 fast message to shard 1.
			for range 10 {
				emit(flow.NewMessage(ctx).SetData(0))
			}
			emit(flow.NewMessage(ctx).SetData(1))
			close(emitted)
			<-stop
		})).
		Logic(logic.NewShard(
			func(msg *flow.Message) int {
				v, _ := flow.Data[int](msg)
				return v
			},
			func(msg *flow.Message, _ func(*flow.Message) error) error {
				v, _ := flow.Data[int](msg)
				if v == 0 {
					<-unblockSlow
				} else {
					close(fastDone)
				}
				return nil
			},
		).Concurrency(2))

	bd := flow.NewBoard("shard-hol")
	_ = bd.Add(src)
	if err := bd.Start(context.Background()); err != nil {
		t.Fatal(err)
	}

	// Fast shard 1 must finish while slow shard 0 is completely blocked.
	select {
	case <-fastDone:
	case <-time.After(time.Second):
		close(unblockSlow)
		t.Fatal("fast shard was blocked by slow shard (head-of-line blocking)")
	}

	close(unblockSlow)
	<-emitted
	if err := bd.Stop(context.Background()); err != nil {
		t.Fatal(err)
	}
}

func TestReduceCountTimeoutAndTailFlush(t *testing.T) {
	var (
		mu      sync.Mutex
		batches [][]int
		errCnt  atomic.Int32
		done    = make(chan struct{})
	)

	src := flow.NewBrick("src").
		Input(input.NewEmitter(16, func(ctx context.Context, stop <-chan struct{}, emit func(*flow.Message) bool) {
			// Batch 1: 3 items (count trigger)
			for _, v := range []int{1, 2, 3} {
				emit(flow.NewMessage(ctx).SetData(v))
			}
			// Batch 2: 2 items then wait > 30ms (time trigger)
			emit(flow.NewMessage(ctx).SetData(4))
			emit(flow.NewMessage(ctx).SetData(5))
			time.Sleep(45 * time.Millisecond)
			// Batch 3: 1 trailing item (tail flush on Stop)
			emit(flow.NewMessage(ctx).SetData(6))
			close(done)
			<-stop
		})).
		Logic(logic.NewBasic(nil)).
		Output(output.NewFork(16))

	red := flow.NewBrick("reduce").
		Input(input.NewBasic(16)).
		Logic(logic.NewReduce(func(batch []*flow.Message, emit func(*flow.Message) error) error {
			nums := make([]int, 0, len(batch))
			for _, m := range batch {
				v, _ := flow.Data[int](m)
				nums = append(nums, v)
			}
			return emit(flow.NewMessage(batch[0].Context()).SetData(nums))
		}).MaxSize(3).MaxWait(20 * time.Millisecond)).
		Output(output.NewFork(16)).
		OnError(func(error) { errCnt.Add(1) })

	sink := flow.NewBrick("sink").
		Input(input.NewBasic(16)).
		Logic(logic.NewBasic(func(msg *flow.Message, _ func(*flow.Message) error) error {
			batch, _ := flow.Data[[]int](msg)
			mu.Lock()
			batches = append(batches, batch)
			mu.Unlock()
			return nil
		}))

	bd := flow.NewBoard("reduce")
	_ = bd.Add(src, red, sink)
	_ = bd.Connect("src", "reduce")
	_ = bd.Connect("reduce", "sink")
	if err := bd.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	<-done
	if err := bd.Stop(context.Background()); err != nil {
		t.Fatal(err)
	}

	if errCnt.Load() != 0 {
		t.Fatalf("unexpected errors: %d", errCnt.Load())
	}
	if len(batches) != 3 {
		t.Fatalf("batches = %v, want 3 batches", batches)
	}
	if !slices.Equal(batches[0], []int{1, 2, 3}) ||
		!slices.Equal(batches[1], []int{4, 5}) ||
		!slices.Equal(batches[2], []int{6}) {
		t.Fatalf("batches = %v, want [[1 2 3] [4 5] [6]]", batches)
	}
}

func TestReduceGroupBy(t *testing.T) {
	type record struct {
		Table string
		Val   int
	}
	type batchResult struct {
		Table string
		Vals  []int
	}

	var (
		mu   sync.Mutex
		got  = make(map[string][][]int)
		done = make(chan struct{})
	)

	src := flow.NewBrick("src").
		Input(input.NewEmitter(16, func(ctx context.Context, stop <-chan struct{}, emit func(*flow.Message) bool) {
			// Interleave "orders" (3 items -> 2 + 1 tail) and "logs" (2 items -> 2).
			emit(flow.NewMessage(ctx).SetData(record{"orders", 1}))
			emit(flow.NewMessage(ctx).SetData(record{"logs", 10}))
			emit(flow.NewMessage(ctx).SetData(record{"orders", 2}))
			emit(flow.NewMessage(ctx).SetData(record{"logs", 20}))
			emit(flow.NewMessage(ctx).SetData(record{"orders", 3}))
			close(done)
			<-stop
		})).
		Logic(logic.NewBasic(nil)).
		Output(output.NewFork(16))

	red := flow.NewBrick("reduce-group").
		Input(input.NewBasic(16)).
		Logic(logic.NewReduce(func(batch []*flow.Message, emit func(*flow.Message) error) error {
			first, _ := flow.Data[record](batch[0])
			vals := make([]int, 0, len(batch))
			for _, m := range batch {
				r, _ := flow.Data[record](m)
				vals = append(vals, r.Val)
			}
			return emit(flow.NewMessage(batch[0].Context()).SetData(batchResult{
				Table: first.Table,
				Vals:  vals,
			}))
		}).GroupBy(func(msg *flow.Message) string {
			r, _ := flow.Data[record](msg)
			return r.Table
		}).MaxSize(2).MaxWait(time.Second)).
		Output(output.NewFork(16))

	sink := flow.NewBrick("sink").
		Input(input.NewBasic(16)).
		Logic(logic.NewBasic(func(msg *flow.Message, _ func(*flow.Message) error) error {
			res, _ := flow.Data[batchResult](msg)
			mu.Lock()
			got[res.Table] = append(got[res.Table], res.Vals)
			mu.Unlock()
			return nil
		}))

	bd := flow.NewBoard("reduce-group")
	_ = bd.Add(src, red, sink)
	_ = bd.Connect("src", "reduce-group")
	_ = bd.Connect("reduce-group", "sink")
	if err := bd.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	<-done
	if err := bd.Stop(context.Background()); err != nil {
		t.Fatal(err)
	}

	if len(got["orders"]) != 2 || !slices.Equal(got["orders"][0], []int{1, 2}) || !slices.Equal(got["orders"][1], []int{3}) {
		t.Fatalf("orders batches = %v, want [[1 2] [3]]", got["orders"])
	}
	if len(got["logs"]) != 1 || !slices.Equal(got["logs"][0], []int{10, 20}) {
		t.Fatalf("logs batches = %v, want [[10 20]]", got["logs"])
	}
}
