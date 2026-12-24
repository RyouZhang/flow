package flow

import (
	"context"
	"errors"
	"time"
)

const (
	DefaultBufferSize       = 64
	DefaultPriorityMaxSpan  = 60 * time.Second
	DefaultPriorityMaxCount = 100_000
)

var (
	ErrNilBrick      = errors.New("flow: brick must not be nil")
	ErrEmptyName     = errors.New("flow: brick name must not be empty")
	ErrDuplicateName = errors.New("flow: duplicate brick name")
	ErrBrickNotFound = errors.New("flow: brick not found on board")
	ErrMissingInput  = errors.New("flow: brick has no input slot")
	ErrMissingLogic  = errors.New("flow: brick has no logic slot")
	ErrMissingOutput = errors.New("flow: source brick has no output slot")
	ErrNotReceiver   = errors.New("flow: target brick input is not a Receiver")
	ErrTypeMismatch  = errors.New("flow: message payload type mismatch")
	ErrBoardStarted  = errors.New("flow: board already started")
	ErrEmptyBoard    = errors.New("flow: board has no bricks")
	ErrCycleDetected = errors.New("flow: cycle detected in board")
)

// Input is the non-generic input slot interface mounted on a Brick.
// Stream returns the Input's own output channel without side effects.
// Input comes in exactly two kinds:
//   - Generator: implements Start(ctx) / Stop() to drive external production and cascading close.
//   - Receiver:  implements Link(<-chan *Message) to receive from upstream Outputs.
type Input interface {
	Stream() <-chan *Message
}

// Generator is the emitter-type Input controlled by Board.Start / Board.Stop.
type Generator interface {
	Input
	Start(ctx context.Context) error
	Stop()
}

// Receiver is the receiver-type Input (Basic, Priority) linked by upstream Outputs.
type Receiver interface {
	Input
	Link(ch <-chan *Message)
}

// SubConfig holds per-subscription options applied via SubOption.
type SubConfig struct {
	Filters  []func(*Message) bool
	DeepCopy func(*Message) (*Message, error)
}

// SubOption configures a single Board.Connect / Output.Subscribe edge.
type SubOption func(*SubConfig)

// Output is the dispatching output slot mounted on a Brick (e.g. Fork, Router).
// Subscribe creates and returns a downstream channel configured by opts.
// Close is called automatically by Brick when Logic.Bind exits to cascade shutdown.
type Output interface {
	Emit(msg *Message) error
	Subscribe(opts ...SubOption) <-chan *Message
	Close()
}

// Logic is the processing slot interface mounted on a Brick.
// Bind connects the Brick's Input stream to its Output emitter, blocking until
// the input stream closes and all in-flight work completes.
type Logic interface {
	Bind(in Input, out Output, onErr func(error))
}
