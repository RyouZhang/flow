package flow

import (
	"sync"

	"github.com/RyouZhang/async-go"
)

type InputBrick struct {
	name string
	lc   ILifeCycle

	mu       sync.Mutex
	started  bool
	stopped  bool
	pumpOnce sync.Once
	kernal   func(chan<- *Message, chan<- error, <-chan bool)
	shutdown chan bool

	chanSize      int
	useDefaultOut bool
	errQueue      chan error
	resQueue      chan *Message
	outQueue      chan *Message
	outQueues     []*routeItem
}

func (b *InputBrick) Name() string {
	return b.name
}

func (b *InputBrick) AddLifeCycle(lc ILifeCycle) {
	b.lc = lc
}

func (b *InputBrick) Output() <-chan *Message {
	b.useDefaultOut = true
	return b.outQueue
}

func (b *InputBrick) RouteOutput(method func(*Message) bool) <-chan *Message {
	output := make(chan *Message, b.chanSize)
	b.outQueues = append(b.outQueues, &routeItem{
		method:   method,
		outQueue: output,
	})
	return output
}

func (b *InputBrick) Errors() <-chan error {
	return b.errQueue
}

func (b *InputBrick) setManaged() {}

func (b *InputBrick) start() {
	b.pumpOnce.Do(func() {
		go b.pump()
	})
}

func (b *InputBrick) Start() {
	b.start()
	b.mu.Lock()
	if b.started || b.stopped {
		b.mu.Unlock()
		return
	}
	b.started = true
	b.mu.Unlock()
	b.loop()
}

func (b *InputBrick) Stop() {
	b.start()
	b.mu.Lock()
	if b.stopped {
		b.mu.Unlock()
		return
	}
	b.stopped = true
	started := b.started
	b.shutdown <- true
	close(b.shutdown)
	b.mu.Unlock()

	if !started {
		close(b.resQueue)
	}
}

func (b *InputBrick) isStopped() bool {
	b.mu.Lock()
	stopped := b.stopped
	b.mu.Unlock()
	return stopped
}

func (b *InputBrick) loop() {
	defer func() {
		close(b.resQueue)
	}()
	if b.kernal == nil {
		return
	}
	for !b.isStopped() {
		_, err := async.Lambda(func() (interface{}, error) {
			b.kernal(b.resQueue, b.errQueue, b.shutdown)
			return nil, nil
		}, 0)
		if err == nil {
			return
		}
		b.errQueue <- err
		if b.isStopped() {
			return
		}
	}
}

func (b *InputBrick) pump() {
	defer func() {
		for _, item := range b.outQueues {
			close(item.outQueue)
		}
		close(b.outQueue)
		close(b.errQueue)
		if b.lc != nil {
			b.lc.Done()
		}
	}()
	for msg := range b.resQueue {
		flag := false
		for _, item := range b.outQueues {
			if item.method == nil {
				continue
			}
			res, err := async.Safety(func() (interface{}, error) {
				res := item.method(msg)
				return res, nil
			})
			if err != nil {
				b.errQueue <- err
			} else {
				if res.(bool) {
					flag = true
					item.outQueue <- msg
					break
				}
			}
		}
		if false == flag && b.useDefaultOut == true {
			b.outQueue <- msg
		}
	}
}

func NewInputBrick(
	name string,
	kernal func(chan<- *Message, chan<- error, <-chan bool),
	chanSize int) *InputBrick {
	b := &InputBrick{
		name:          name,
		kernal:        kernal,
		chanSize:      chanSize,
		useDefaultOut: false,
		shutdown:      make(chan bool, 1),
		errQueue:      make(chan error, 8),
		resQueue:      make(chan *Message, chanSize),
		outQueue:      make(chan *Message, chanSize),
		outQueues:     make([]*routeItem, 0),
	}
	return b
}
