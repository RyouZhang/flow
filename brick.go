package flow

import (
	"context"
	"fmt"
	"sync"

	"github.com/RyouZhang/async-go/v2"
)

// Brick is a non-generic stream component composed of 3 pluggable slots
// (Input / Logic / Output) and 3 lifecycle callbacks (OnInit / OnDestroy / OnError).
// Every Brick has an Input (Generator or Receiver) and a Logic; Output is optional
// (omitted for terminal Sinks). Lifecycle execution is orchestrated by Board.
type Brick struct {
	name string

	input  Input
	logic  Logic
	output Output

	onInit    func(context.Context) error
	onDestroy func(context.Context) error
	onError   func(error)
}

// NewBrick creates a Brick configured via chained methods.
func NewBrick(name string) *Brick {
	return &Brick{name: name}
}

func (b *Brick) Name() string {
	return b.name
}

// Input plugs an Input module into the input slot (Generator or Receiver).
func (b *Brick) Input(in Input) *Brick {
	b.input = in
	return b
}

// Logic plugs a Logic module into the logic slot (required).
func (b *Brick) Logic(logic Logic) *Brick {
	b.logic = logic
	return b
}

// Output plugs an Output module into the output slot (optional for Sinks).
func (b *Brick) Output(out Output) *Brick {
	b.output = out
	return b
}

// OnInit registers a callback executed synchronously by Board.Start before running.
func (b *Brick) OnInit(fn func(context.Context) error) *Brick {
	b.onInit = fn
	return b
}

// OnDestroy registers a callback executed after the brick completely finishes draining.
func (b *Brick) OnDestroy(fn func(context.Context) error) *Brick {
	b.onDestroy = fn
	return b
}

// OnError registers this brick's independent error callback.
func (b *Brick) OnError(fn func(error)) *Brick {
	b.onError = fn
	return b
}

func (b *Brick) validate() error {
	if b.name == "" {
		return ErrEmptyName
	}
	if b.input == nil {
		return ErrMissingInput
	}
	if b.logic == nil {
		return ErrMissingLogic
	}
	return nil
}

func (b *Brick) generator() (Generator, bool) {
	g, ok := b.input.(Generator)
	return g, ok
}

func (b *Brick) reportError(err error) {
	if err == nil || b.onError == nil {
		return
	}
	_, _ = async.Safety(func() (struct{}, error) {
		b.onError(err)
		return struct{}{}, nil
	})
}

func (b *Brick) init(ctx context.Context) error {
	if b.onInit == nil {
		return nil
	}
	_, err := async.Safety(func() (struct{}, error) {
		return struct{}{}, b.onInit(ctx)
	})
	return err
}

func (b *Brick) destroy(ctx context.Context) {
	if b.onDestroy != nil {
		_, err := async.Safety(func() (struct{}, error) {
			return struct{}{}, b.onDestroy(ctx)
		})
		if err != nil {
			b.reportError(err)
		}
	}
}

// build runs OnInit synchronously, then launches the listening goroutine that
// binds Input -> Logic -> Output (if present), closes Output to cascade
// shutdown on exit, and runs OnDestroy.
func (b *Brick) build(ctx context.Context, wg *sync.WaitGroup) error {
	if err := b.init(ctx); err != nil {
		return fmt.Errorf("flow: init brick %q: %w", b.name, err)
	}

	wg.Add(1)
	go func() {
		defer func() {
			if b.output != nil {
				b.output.Close()
			}
			b.destroy(ctx)
			wg.Done()
		}()

		_, err := async.Safety(func() (struct{}, error) {
			b.logic.Bind(b.input, b.output, b.reportError)
			return struct{}{}, nil
		})
		if err != nil {
			b.reportError(err)
		}
	}()
	return nil
}
