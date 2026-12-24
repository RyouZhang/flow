package flow

import (
	"context"
	"fmt"
	"slices"
	"sync"
)

type edge struct {
	from string
	to   string
}

// Board orchestrates a DAG of Bricks indexed by Brick name, owning topology
// (Add / Connect) and lifecycle control (Start / Stop).
type Board struct {
	name   string
	bricks map[string]*Brick
	edges  []edge

	started    bool
	cancel     context.CancelFunc
	stopOnce   sync.Once
	generators []Generator
	wg         sync.WaitGroup
}

// NewBoard creates a named Board.
func NewBoard(name string) *Board {
	return &Board{
		name:   name,
		bricks: make(map[string]*Brick),
	}
}

func (bd *Board) Name() string {
	return bd.name
}

// Add validates and registers one or more Bricks onto the Board by name.
func (bd *Board) Add(bricks ...*Brick) error {
	if bd.started {
		return ErrBoardStarted
	}
	for _, b := range bricks {
		if b == nil {
			return ErrNilBrick
		}
		if err := b.validate(); err != nil {
			return fmt.Errorf("flow: brick %q: %w", b.Name(), err)
		}
		if _, dup := bd.bricks[b.Name()]; dup {
			return fmt.Errorf("%w: %s", ErrDuplicateName, b.Name())
		}
		bd.bricks[b.Name()] = b
	}
	return nil
}

// WithFilter attaches one or more predicates (AND chain) to a subscription.
func WithFilter(filters ...func(*Message) bool) SubOption {
	return func(cfg *SubConfig) {
		for _, f := range filters {
			if f != nil {
				cfg.Filters = append(cfg.Filters, f)
			}
		}
	}
}

// WithDeepCopy enables deep-copying messages for this subscriber when fanning out
// to multiple targets. Omitting fn uses Message.Clone(); passing a custom func overrides it.
func WithDeepCopy(fn ...func(*Message) (*Message, error)) SubOption {
	return func(cfg *SubConfig) {
		if len(fn) > 0 && fn[0] != nil {
			cfg.DeepCopy = fn[0]
			return
		}
		cfg.DeepCopy = func(m *Message) (*Message, error) {
			return m.Clone(), nil
		}
	}
}

// Connect wires from -> to by Brick name with optional SubOptions
// (e.g. WithFilter, WithDeepCopy). Both Bricks must already be registered via Add.
func (bd *Board) Connect(from, to string, opts ...SubOption) error {
	if bd.started {
		return ErrBoardStarted
	}
	src, ok := bd.bricks[from]
	if !ok {
		return fmt.Errorf("%w: %s", ErrBrickNotFound, from)
	}
	dst, ok := bd.bricks[to]
	if !ok {
		return fmt.Errorf("%w: %s", ErrBrickNotFound, to)
	}
	if src.output == nil {
		return ErrMissingOutput
	}
	recv, ok := dst.input.(Receiver)
	if !ok {
		return ErrNotReceiver
	}

	recv.Link(src.output.Subscribe(opts...))

	bd.edges = append(bd.edges, edge{from: from, to: to})
	return nil
}

// Start validates DAG acyclicity, builds every Brick downstream -> upstream
// (OnInit + listening goroutine), and starts all Generators.
func (bd *Board) Start(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if bd.started {
		return ErrBoardStarted
	}
	if len(bd.bricks) == 0 {
		return ErrEmptyBoard
	}

	ordered, err := topologicalOrder(bd.bricks, bd.edges)
	if err != nil {
		return err
	}

	runCtx, cancel := context.WithCancel(ctx)
	for i := len(ordered) - 1; i >= 0; i-- {
		if err := ordered[i].build(runCtx, &bd.wg); err != nil {
			cancel()
			return err
		}
	}

	var generators []Generator
	for _, b := range ordered {
		if g, ok := b.generator(); ok {
			generators = append(generators, g)
		}
	}

	for _, g := range generators {
		if err := g.Start(runCtx); err != nil {
			cancel()
			return err
		}
	}

	bd.cancel = cancel
	bd.generators = generators
	bd.started = true
	return nil
}

// Stop halts all Generators to cascade graceful shutdown and waits for all Bricks
// to drain and run OnDestroy. If stopCtx expires first, runCtx is cancelled.
func (bd *Board) Stop(stopCtx context.Context) error {
	if !bd.started {
		return nil
	}
	if stopCtx == nil {
		stopCtx = context.Background()
	}

	bd.stopOnce.Do(func() {
		for _, g := range bd.generators {
			g.Stop()
		}
	})

	done := make(chan struct{})
	go func() {
		bd.wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		bd.cancel()
		return nil
	case <-stopCtx.Done():
		bd.cancel()
		<-done
		return stopCtx.Err()
	}
}

func topologicalOrder(bricks map[string]*Brick, edges []edge) ([]*Brick, error) {
	adj := make(map[string][]string, len(bricks))
	inDeg := make(map[string]int, len(bricks))
	for name := range bricks {
		inDeg[name] = 0
	}
	for _, e := range edges {
		if !slices.Contains(adj[e.from], e.to) {
			adj[e.from] = append(adj[e.from], e.to)
			inDeg[e.to]++
		}
	}

	queue := make([]string, 0, len(bricks))
	for name, d := range inDeg {
		if d == 0 {
			queue = append(queue, name)
		}
	}

	ordered := make([]*Brick, 0, len(bricks))
	for len(queue) > 0 {
		u := queue[0]
		queue = queue[1:]
		ordered = append(ordered, bricks[u])
		for _, v := range adj[u] {
			inDeg[v]--
			if inDeg[v] == 0 {
				queue = append(queue, v)
			}
		}
	}

	if len(ordered) != len(bricks) {
		return nil, ErrCycleDetected
	}
	return ordered, nil
}
