package input

import (
	"context"
	"errors"

	"github.com/RyouZhang/async-go/v2"
	"github.com/RyouZhang/flow/v2"
)

var ErrNilEmitterFunc = errors.New("input: emitter func must not be nil")

// Emitter is a function-driven Generator Input (implements flow.Generator).
// It runs fn in a goroutine on Start(ctx), signals stop on Stop(), and closes
// its output channel when fn returns to cascade graceful shutdown downstream.
type Emitter struct {
	// Configuration
	fn func(ctx context.Context, stop <-chan struct{}, emit func(*flow.Message) bool)

	// Channels
	out    chan *flow.Message
	stopCh chan struct{}
}

// NewEmitter creates a function-driven Generator Input with channel buffer depth
// bufSize (defaults to flow.DefaultBufferSize when bufSize <= 0).
func NewEmitter(
	bufSize int,
	fn func(ctx context.Context, stop <-chan struct{}, emit func(*flow.Message) bool),
) *Emitter {
	if bufSize <= 0 {
		bufSize = flow.DefaultBufferSize
	}
	return &Emitter{
		fn:     fn,
		out:    make(chan *flow.Message, bufSize),
		stopCh: make(chan struct{}),
	}
}

func (e *Emitter) Stream() <-chan *flow.Message {
	return e.out
}

func (e *Emitter) Start(ctx context.Context) error {
	if e.fn == nil {
		return ErrNilEmitterFunc
	}
	if ctx == nil {
		ctx = context.Background()
	}
	go func() {
		defer close(e.out)
		_, err := async.Safety(func() (struct{}, error) {
			e.fn(ctx, e.stopCh, func(msg *flow.Message) bool {
				return e.emit(ctx, msg)
			})
			return struct{}{}, nil
		})
		if err != nil {
			// On panic, keep out open until Board.Stop() or ctx cancellation.
			select {
			case <-e.stopCh:
			case <-ctx.Done():
			}
		}
	}()
	return nil
}

func (e *Emitter) Stop() {
	close(e.stopCh)
}

func (e *Emitter) emit(ctx context.Context, msg *flow.Message) bool {
	if msg == nil {
		return true
	}
	select {
	case e.out <- msg:
		return true
	case <-ctx.Done():
		return false
	}
}
