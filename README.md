# flow v2

A lightweight, modular, pure-channel DAG data & logic processing framework for Go (Go 1.22+).

## Design Philosophy

- **Clear Boundaries**: Every `Brick` is composed of 3 pluggable slots (`Input` / `Logic` / optional `Output`) and 3 lifecycle callbacks (`OnInit` / `OnDestroy` / `OnError`). `Board` owns topology (`Add` / `Connect`) and lifecycle (`Start` / `Stop`).
- **Non-Generic Pipeline + Safe Typed Extraction**: Core interfaces are non-generic (`*flow.Message`) with zero `reflect` and zero boilerplate; business code extracts typed payloads safely via `flow.Data[T](msg)`.
- **Pure Channel Cascading Close**: Stopping a `Board` signals `Generator` inputs to stop, which closes channels downstream through every `Input` → `Logic` → `Output.Close()` → `OnDestroy` until the entire DAG drains gracefully.
- **Lazy & Zero-Copy by Default**: Concurrency in `logic.Basic` and `logic.Shard` spawns goroutines lazily on demand; `output.Fork` and `output.Router` deliver zero-copy by default, with per-subscriber `flow.WithDeepCopy(...)` opt-in.

## Install

```bash
go get github.com/RyouZhang/flow/v2
```

## Architecture

### Core (`package flow`)

```go
type Input interface {
	Stream() <-chan *Message
}

type Generator interface {
	Input
	Start(ctx context.Context) error
	Stop()
}

type Receiver interface {
	Input
	Link(ch <-chan *Message)
}

type Output interface {
	Emit(msg *Message) error
	Subscribe(opts ...SubOption) <-chan *Message
	Close()
}

type Logic interface {
	Bind(in Input, out Output, onErr func(error))
}
```

### Built-in Modules

| Package | Module | Description |
| --- | --- | --- |
| `input` | `NewBasic(bufSize)` | Default fair fan-in Receiver (`0/1/N` upstreams) with cascading close |
| `input` | `NewPriority(bufSize)` | FIFO-priority Receiver with anti-starvation (`MaxSpan` / `MaxCount`) |
| `input` | `NewEmitter(bufSize, fn)` | Function-driven `Generator` (or implement `flow.Generator` directly for Kafka, HTTP, etc.) |
| `logic` | `NewBasic(fn)` | Default competitive consumer (`Concurrency(n)` lazy semaphore; `fn == nil` = pass-through; omit `Output` = Sink) |
| `logic` | `NewShard(shardFn, fn)` | Key-partitioned concurrency with per-shard FIFO order, lazy workers, and zero head-of-line blocking |
| `logic` | `NewReduce(fn)` | Count/time micro-batching (`MaxSize` / `MaxWait`) with optional `GroupBy(keyFn)` and tail-batch flush |
| `output` | `NewFork(bufSize)` | Fan-out broadcast with independent per-subscriber `WithFilter` and `WithDeepCopy` |
| `output` | `NewRouter(bufSize)` | Exclusive top-to-bottom routing (`if / else if / else`); drops unmatched messages if no default branch |

## Quick Start

```go
package main

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/RyouZhang/flow/v2"
	"github.com/RyouZhang/flow/v2/input"
	"github.com/RyouZhang/flow/v2/logic"
	"github.com/RyouZhang/flow/v2/output"
)

func main() {
	src := flow.NewBrick("source").
		Input(input.NewEmitter(64, func(ctx context.Context, stop <-chan struct{}, emit func(*flow.Message) bool) {
			for i := 1; i <= 20; i++ {
				if !emit(flow.NewMessage(ctx).SetData(i)) {
					return
				}
			}
			<-stop
		})).
		Logic(logic.NewBasic(nil)). // pass-through
		Output(output.NewRouter(64))

	vip := flow.NewBrick("vip").
		Input(input.NewBasic(64)).
		Logic(logic.NewBasic(func(msg *flow.Message, _ func(*flow.Message) error) error {
			v, _ := flow.Data[int](msg)
			fmt.Println("VIP:", v)
			return nil
		}).Concurrency(2))

	normal := flow.NewBrick("normal").
		Input(input.NewBasic(64)).
		Logic(logic.NewReduce(func(batch []*flow.Message, _ func(*flow.Message) error) error {
			fmt.Printf("Normal batch (%d items)\n", len(batch))
			return nil
		}).MaxSize(5).MaxWait(100 * time.Millisecond))

	board := flow.NewBoard("orders")
	if err := board.Add(src, vip, normal); err != nil {
		log.Fatal(err)
	}
	if err := board.Connect("source", "vip", flow.WithFilter(func(m *flow.Message) bool {
		v, ok := flow.Data[int](m)
		return ok && v >= 15
	})); err != nil {
		log.Fatal(err)
	}
	if err := board.Connect("source", "normal"); err != nil { // default branch
		log.Fatal(err)
	}

	if err := board.Start(context.Background()); err != nil {
		log.Fatal(err)
	}

	time.Sleep(150 * time.Millisecond)

	stopCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := board.Stop(stopCtx); err != nil {
		log.Fatal(err)
	}
}
```

## License

MIT
