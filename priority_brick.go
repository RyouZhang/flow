package flow

import (
	"reflect"
	"sort"
	"sync"
	"time"

	"github.com/RyouZhang/async-go"
)

const (
	maxCount = 100_000
	// ms
	maxSpan = 60000
)

type mQueue struct {
	idx    int
	queue  <-chan *Message
	ts     int64
	closed bool
}

type PriorityBrick struct {
	name string
	lc   ILifeCycle

	workers chan bool
	wg      sync.WaitGroup
	kernal  func(*Message, chan<- *Message) error

	// support merge
	mu        sync.Mutex
	managed   bool
	started   bool
	startOnce sync.Once
	inQueues  []*mQueue
	resQueue  chan *Message

	// support route
	chanSize      int
	outQueues     []*routeItem
	useDefaultOut bool
	outQueue      chan *Message
	errQueue      chan error
}

func (b *PriorityBrick) Name() string {
	return b.name
}

func (b *PriorityBrick) AddLifeCycle(lc ILifeCycle) {
	b.lc = lc
}

func (b *PriorityBrick) setManaged() {
	b.mu.Lock()
	b.managed = true
	b.mu.Unlock()
}

func (b *PriorityBrick) start() {
	b.mu.Lock()
	if b.started {
		b.mu.Unlock()
		return
	}
	b.started = true
	b.mu.Unlock()

	b.startOnce.Do(func() {
		go b.loop()
		go b.pump()
	})
}

func (b *PriorityBrick) Linked(queue <-chan *Message) {
	b.mu.Lock()
	idx := len(b.inQueues)
	b.inQueues = append(b.inQueues, &mQueue{
		idx:   idx,
		queue: queue,
		ts:    time.Now().UnixMilli(),
	})
	shouldStart := !b.managed
	b.mu.Unlock()

	if shouldStart {
		b.start()
	}
}

func (b *PriorityBrick) Output() <-chan *Message {
	b.useDefaultOut = true
	return b.outQueue
}

func (b *PriorityBrick) RouteOutput(method func(*Message) bool) <-chan *Message {
	output := make(chan *Message, b.chanSize)
	b.outQueues = append(b.outQueues, &routeItem{
		method:   method,
		outQueue: output,
	})
	return output
}

func (b *PriorityBrick) Errors() <-chan error {
	return b.errQueue
}

func (b *PriorityBrick) dispatch(msg *Message) {
	b.workers <- true
	b.wg.Add(1)
	go func(msg *Message) {
		defer func() {
			b.wg.Done()
			<-b.workers
		}()
		_, err := async.Safety(func() (interface{}, error) {
			err := b.kernal(msg, b.resQueue)
			return nil, err
		})
		if err != nil {
			b.errQueue <- err
		}
	}(msg)
}

func sortPriorityQueues(queues []*mQueue, now int64) {
	score := func(mq *mQueue) int {
		if now-mq.ts > maxSpan {
			return mq.idx - 2
		}
		return mq.idx
	}
	sort.Slice(queues, func(i, j int) bool {
		si, sj := score(queues[i]), score(queues[j])
		if si != sj {
			return si < sj
		}
		return queues[i].idx < queues[j].idx
	})
}

func (b *PriorityBrick) loop() {
	defer func() {
		b.wg.Wait()
		close(b.resQueue)
	}()

	b.mu.Lock()
	queues := make([]*mQueue, len(b.inQueues))
	copy(queues, b.inQueues)
	b.mu.Unlock()

	now := time.Now().UnixMilli()
	for _, mq := range queues {
		mq.ts = now
	}

	count := 0
	for {
		if count >= maxCount {
			sortPriorityQueues(queues, time.Now().UnixMilli())
			count = 0
		}

		now = time.Now().UnixMilli()
		processed := false
		active := make([]*mQueue, 0, len(queues))

		for _, mq := range queues {
			if mq.closed {
				continue
			}
			select {
			case msg, ok := <-mq.queue:
				if !ok {
					mq.closed = true
					continue
				}
				mq.ts = now
				b.dispatch(msg)
				count++
				processed = true
			default:
				mq.ts = now
				active = append(active, mq)
			}
			if processed {
				break
			}
		}

		if processed {
			continue
		}
		if len(active) == 0 {
			return
		}
		if len(active) == 1 {
			msg, ok := <-active[0].queue
			if !ok {
				active[0].closed = true
			} else {
				active[0].ts = time.Now().UnixMilli()
				b.dispatch(msg)
				count++
			}
			continue
		}

		cases := make([]reflect.SelectCase, len(active))
		for i, mq := range active {
			cases[i] = reflect.SelectCase{
				Dir:  reflect.SelectRecv,
				Chan: reflect.ValueOf(mq.queue),
			}
		}
		chosen, recv, ok := reflect.Select(cases)
		mq := active[chosen]
		if !ok {
			mq.closed = true
		} else {
			mq.ts = time.Now().UnixMilli()
			b.dispatch(recv.Interface().(*Message))
			count++
		}
	}
}

func (b *PriorityBrick) pump() {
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

func NewPriorityBrick(
	name string,
	kernal func(*Message, chan<- *Message) error,
	max_worker int,
	chanSize int) *PriorityBrick {
	if max_worker <= 1 {
		max_worker = 1
	}
	l := &PriorityBrick{
		name:          name,
		kernal:        kernal,
		chanSize:      chanSize,
		useDefaultOut: false,
		workers:       make(chan bool, max_worker),
		outQueue:      make(chan *Message, chanSize),
		errQueue:      make(chan error, 8),
		inQueues:      make([]*mQueue, 0),
		resQueue:      make(chan *Message, chanSize),
		outQueues:     make([]*routeItem, 0),
	}
	return l
}
