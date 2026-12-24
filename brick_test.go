package flow_test

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/RyouZhang/flow/v2"
	"github.com/RyouZhang/flow/v2/input"
	"github.com/RyouZhang/flow/v2/output"
)

type logicFunc struct {
	fn func(in <-chan *flow.Message, emit func(*flow.Message) error, onErr func(error))
}

func (l *logicFunc) Bind(in flow.Input, out flow.Output, onErr func(error)) {
	inCh := in.Stream()
	emitFn := func(msg *flow.Message) error {
		if out == nil {
			return nil
		}
		return out.Emit(msg)
	}
	l.fn(inCh, emitFn, onErr)
}

func TestBoardEndToEndWithEmitterInput(t *testing.T) {
	var (
		initOrder    []string
		destroyCount atomic.Int32
		errCount     atomic.Int32
		vipGot       []int
		defGot       []int
		mu           sync.Mutex
		emittedAll   = make(chan struct{})
	)

	recordInit := func(name string) func(context.Context) error {
		return func(context.Context) error {
			mu.Lock()
			initOrder = append(initOrder, name)
			mu.Unlock()
			return nil
		}
	}
	recordDestroy := func(context.Context) error {
		destroyCount.Add(1)
		return nil
	}

	parseBrick := flow.NewBrick("kafka-parse").
		Input(input.NewEmitter(0, func(ctx context.Context, stop <-chan struct{}, emit func(*flow.Message) bool) {
			for _, v := range []int{1, -5, 10, 20, 2} {
				emit(flow.NewMessage(ctx).SetData(v))
			}
			close(emittedAll)
			<-stop
		})).
		Logic(&logicFunc{
			fn: func(in <-chan *flow.Message, emit func(*flow.Message) error, onErr func(error)) {
				for msg := range in {
					v, _ := flow.Data[int](msg)
					if v < 0 {
						onErr(errors.New("negative"))
						continue
					}
					_ = emit(msg)
				}
			},
		}).
		Output(output.NewRouter(flow.DefaultBufferSize)).
		OnInit(recordInit("kafka-parse")).
		OnDestroy(recordDestroy).
		OnError(func(err error) { errCount.Add(1) })

	vipBrick := flow.NewBrick("vip").
		Input(input.NewBasic(flow.DefaultBufferSize)).
		Logic(&logicFunc{
			fn: func(in <-chan *flow.Message, _ func(*flow.Message) error, _ func(error)) {
				for msg := range in {
					v, _ := flow.Data[int](msg)
					mu.Lock()
					vipGot = append(vipGot, v)
					mu.Unlock()
				}
			},
		}).
		OnInit(recordInit("vip")).
		OnDestroy(recordDestroy)

	defBrick := flow.NewBrick("def").
		Input(input.NewBasic(flow.DefaultBufferSize)).
		Logic(&logicFunc{
			fn: func(in <-chan *flow.Message, _ func(*flow.Message) error, _ func(error)) {
				for msg := range in {
					v, _ := flow.Data[int](msg)
					mu.Lock()
					defGot = append(defGot, v)
					mu.Unlock()
				}
			},
		}).
		OnInit(recordInit("def")).
		OnDestroy(recordDestroy)

	board := flow.NewBoard("orders")
	if err := board.Add(parseBrick, vipBrick, defBrick); err != nil {
		t.Fatal(err)
	}
	if err := board.Connect("kafka-parse", "vip", flow.WithFilter(func(m *flow.Message) bool {
		v, ok := flow.Data[int](m)
		return ok && v >= 10
	})); err != nil {
		t.Fatal(err)
	}
	if err := board.Connect("kafka-parse", "def"); err != nil {
		t.Fatal(err)
	}

	if err := board.Start(context.Background()); err != nil {
		t.Fatalf("Board.Start failed: %v", err)
	}
	<-emittedAll
	if err := board.Stop(context.Background()); err != nil {
		t.Fatalf("Board.Stop failed: %v", err)
	}

	if len(initOrder) != 3 || initOrder[2] != "kafka-parse" {
		t.Fatalf("initOrder = %v, want kafka-parse initialized last", initOrder)
	}
	if destroyCount.Load() != 3 {
		t.Fatalf("destroyCount = %d, want 3", destroyCount.Load())
	}
	if errCount.Load() != 1 {
		t.Fatalf("errCount = %d, want 1", errCount.Load())
	}
	if len(vipGot) != 2 || len(defGot) != 2 {
		t.Fatalf("vipGot=%v defGot=%v, want 2 each", vipGot, defGot)
	}
}

func TestBoardStopTimeoutForcesCancel(t *testing.T) {
	src := flow.NewBrick("stuck-src").
		Input(input.NewEmitter(0, func(ctx context.Context, _ <-chan struct{}, _ func(*flow.Message) bool) {
			<-ctx.Done()
		})).
		Logic(&logicFunc{
			fn: func(in <-chan *flow.Message, emit func(*flow.Message) error, _ func(error)) {
				for msg := range in {
					_ = emit(msg)
				}
			},
		}).
		Output(output.NewFork(flow.DefaultBufferSize))

	sink := flow.NewBrick("sink").
		Input(input.NewBasic(flow.DefaultBufferSize)).
		Logic(&logicFunc{
			fn: func(in <-chan *flow.Message, _ func(*flow.Message) error, _ func(error)) {
				for range in {
				}
			},
		})

	board := flow.NewBoard("timeout-test")
	if err := board.Add(src, sink); err != nil {
		t.Fatal(err)
	}
	if err := board.Connect("stuck-src", "sink"); err != nil {
		t.Fatal(err)
	}

	if err := board.Start(context.Background()); err != nil {
		t.Fatal(err)
	}

	stopCtx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if err := board.Stop(stopCtx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Stop = %v, want DeadlineExceeded", err)
	}
}

func TestConnectAndBoardValidation(t *testing.T) {
	newNoop := func() *logicFunc {
		return &logicFunc{
			fn: func(in <-chan *flow.Message, _ func(*flow.Message) error, _ func(error)) {
				for range in {
				}
			},
		}
	}
	newSrcIn := func() *input.Emitter {
		return input.NewEmitter(0, func(context.Context, <-chan struct{}, func(*flow.Message) bool) {})
	}

	// 1. Add validation checks: nil, empty name, missing input, missing logic, duplicate name.
	if err := flow.NewBoard("nil").Add(nil); !errors.Is(err, flow.ErrNilBrick) {
		t.Fatalf("Add(nil) = %v, want ErrNilBrick", err)
	}
	if err := flow.NewBoard("empty-name").Add(flow.NewBrick("").Input(newSrcIn()).Logic(newNoop())); !errors.Is(err, flow.ErrEmptyName) {
		t.Fatalf("Add(empty name) = %v, want ErrEmptyName", err)
	}
	if err := flow.NewBoard("no-in").Add(flow.NewBrick("no-in").Logic(newNoop())); !errors.Is(err, flow.ErrMissingInput) {
		t.Fatalf("Add(no-in) = %v, want ErrMissingInput", err)
	}
	if err := flow.NewBoard("no-logic").Add(flow.NewBrick("no-logic").Input(input.NewBasic(flow.DefaultBufferSize))); !errors.Is(err, flow.ErrMissingLogic) {
		t.Fatalf("Add(no-logic) = %v, want ErrMissingLogic", err)
	}

	dup1 := flow.NewBrick("dup").Input(newSrcIn()).Logic(newNoop())
	dup2 := flow.NewBrick("dup").Input(newSrcIn()).Logic(newNoop())
	if err := flow.NewBoard("dup-bd").Add(dup1, dup2); !errors.Is(err, flow.ErrDuplicateName) {
		t.Fatalf("Add(dup) = %v, want ErrDuplicateName", err)
	}

	// 2. Connect checks: not found, missing output, cannot connect into Generator Input.
	connBoard := flow.NewBoard("conn-checks")
	src := flow.NewBrick("src").Input(newSrcIn()).Logic(newNoop()).Output(output.NewFork(flow.DefaultBufferSize))
	sink := flow.NewBrick("sink").Input(input.NewBasic(flow.DefaultBufferSize)).Logic(newNoop())
	if err := connBoard.Add(src, sink); err != nil {
		t.Fatal(err)
	}
	if err := connBoard.Connect("missing", "sink"); !errors.Is(err, flow.ErrBrickNotFound) {
		t.Fatalf("Connect(missing src) = %v, want ErrBrickNotFound", err)
	}
	if err := connBoard.Connect("src", "missing"); !errors.Is(err, flow.ErrBrickNotFound) {
		t.Fatalf("Connect(missing dst) = %v, want ErrBrickNotFound", err)
	}
	if err := connBoard.Connect("sink", "src"); !errors.Is(err, flow.ErrMissingOutput) {
		t.Fatalf("Connect(no output) = %v, want ErrMissingOutput", err)
	}
	if err := connBoard.Connect("src", "src"); !errors.Is(err, flow.ErrNotReceiver) {
		t.Fatalf("Connect(into generator) = %v, want ErrNotReceiver", err)
	}
	if err := connBoard.Connect("src", "sink"); err != nil {
		t.Fatalf("Connect(src->sink) failed: %v", err)
	}

	// 3. Start checks: empty board, cycle, OnInit failure.
	if err := flow.NewBoard("empty").Start(context.Background()); !errors.Is(err, flow.ErrEmptyBoard) {
		t.Fatalf("Start(empty) = %v, want ErrEmptyBoard", err)
	}

	nodeA := flow.NewBrick("A").Input(input.NewBasic(flow.DefaultBufferSize)).Logic(newNoop()).Output(output.NewFork(flow.DefaultBufferSize))
	nodeB := flow.NewBrick("B").Input(input.NewBasic(flow.DefaultBufferSize)).Logic(newNoop()).Output(output.NewFork(flow.DefaultBufferSize))
	cycleBd := flow.NewBoard("cycle")
	_ = cycleBd.Add(nodeA, nodeB)
	_ = cycleBd.Connect("A", "B")
	_ = cycleBd.Connect("B", "A")
	if err := cycleBd.Start(context.Background()); !errors.Is(err, flow.ErrCycleDetected) {
		t.Fatalf("Start(cycle) = %v, want ErrCycleDetected", err)
	}

	initErr := errors.New("src-init-boom")
	failSrc := flow.NewBrick("src").Input(newSrcIn()).Logic(newNoop()).Output(output.NewFork(flow.DefaultBufferSize)).
		OnInit(func(context.Context) error { return initErr })
	failDst := flow.NewBrick("dst").Input(input.NewBasic(flow.DefaultBufferSize)).Logic(newNoop())
	failBd := flow.NewBoard("init-fail")
	_ = failBd.Add(failSrc, failDst)
	_ = failBd.Connect("src", "dst")
	if err := failBd.Start(context.Background()); !errors.Is(err, initErr) {
		t.Fatalf("Start(init-fail) = %v, want %v", err, initErr)
	}
}
