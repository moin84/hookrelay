package broker

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"hookrelay/pkg/events"
	"hookrelay/pkg/logging"
)

type Consumer struct {
	Address string
	Channel string
	Workers int
	Handle  func(context.Context, events.Envelope) error
	active  atomic.Int32
}

func (c *Consumer) Ready() error {
	if c.active.Load() == 0 {
		return errors.New("no active RabbitMQ consumers")
	}
	return nil
}

func (c *Consumer) Run(ctx context.Context) {
	var group sync.WaitGroup
	for i := 0; i < c.Workers; i++ {
		group.Add(1)
		go func() {
			defer group.Done()
			for ctx.Err() == nil {
				err := c.consume(ctx)
				if ctx.Err() == nil {
					slog.Warn("RabbitMQ consumer restarting", "channel", c.Channel, "error", err)
					sleep(ctx, time.Second)
				}
			}
		}()
	}
	group.Wait()
}

func (c *Consumer) consume(ctx context.Context) error {
	s, err := connect(ctx, c.Address)
	if err != nil {
		return err
	}
	defer s.close()
	if err := s.ch.Qos(1, 0, false); err != nil {
		return err
	}
	inbox, err := s.ch.Consume(queueName(c.Channel), "", false, false, false, false, nil)
	if err != nil {
		return err
	}
	if err := s.wire.SetDeadline(time.Time{}); err != nil {
		return err
	}
	c.active.Add(1)
	defer c.active.Add(-1)

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case raw, ok := <-inbox:
			if !ok {
				return errors.New("RabbitMQ deliveries closed")
			}
			var msg events.Envelope
			valid := len(raw.Body) <= 4096 && json.Unmarshal(raw.Body, &msg) == nil && msg.Valid(c.Channel)
			var handleErr error
			if valid {
				handleErr = c.Handle(logging.Context(ctx, msg.TraceID), msg)
			}
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if handleErr != nil {
				slog.Error("delivery processing failed", "trace_id", msg.TraceID, "delivery_id", msg.DeliveryID, "error", handleErr)
				if !sleep(ctx, time.Second) {
					return ctx.Err()
				}
			}
			if err := s.wire.SetWriteDeadline(time.Now().Add(5 * time.Second)); err != nil {
				return err
			}
			if !valid || handleErr != nil {
				err = raw.Nack(false, valid)
			} else {
				err = raw.Ack(false)
			}
			if err != nil {
				return err
			}
			if err := s.wire.SetWriteDeadline(time.Time{}); err != nil {
				return err
			}
		}
	}
}
