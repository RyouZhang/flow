package output

import (
	"github.com/RyouZhang/async-go/v2"
	"github.com/RyouZhang/flow/v2"
)

type subscriber struct {
	ch       chan *flow.Message
	filters  []func(*flow.Message) bool
	deepCopy func(*flow.Message) (*flow.Message, error)
}

func newSubscriber(bufSize int, opts []flow.SubOption) *subscriber {
	var cfg flow.SubConfig
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	return &subscriber{
		ch:       make(chan *flow.Message, bufSize),
		filters:  cfg.Filters,
		deepCopy: cfg.DeepCopy,
	}
}

func (s *subscriber) match(msg *flow.Message) (bool, error) {
	for _, filter := range s.filters {
		ok, err := async.Safety(func() (bool, error) {
			return filter(msg), nil
		})
		if err != nil {
			return false, err
		}
		if !ok {
			return false, nil
		}
	}
	return true, nil
}

func (s *subscriber) send(msg *flow.Message) error {
	if s.deepCopy != nil {
		var err error
		msg, err = async.Safety(func() (*flow.Message, error) {
			return s.deepCopy(msg)
		})
		if err != nil || msg == nil {
			return err
		}
	}
	ctx := msg.Context()
	select {
	case s.ch <- msg:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
