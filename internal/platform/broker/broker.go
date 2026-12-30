package broker

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	"hookrelay/pkg/events"
)

const exchange = "hookrelay.deliveries"

type session struct {
	conn *amqp.Connection
	wire net.Conn
	ch   *amqp.Channel
}

func connect(ctx context.Context, address string) (*session, error) {
	s := &session{}
	cfg := amqp.Config{
		Heartbeat: 10 * time.Second,
		Dial: func(network, addr string) (net.Conn, error) {
			dialer := net.Dialer{Timeout: 5 * time.Second}
			conn, err := dialer.DialContext(ctx, network, addr)
			if err != nil {
				return nil, err
			}
			s.wire = conn
			if err := conn.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
				conn.Close()
				return nil, err
			}
			return conn, nil
		},
	}
	var err error
	s.conn, err = amqp.DialConfig(address, cfg)
	if err != nil {
		// Connection errors from the AMQP client can include credentials.
		return nil, errors.New("RabbitMQ connection failed")
	}
	// The client clears the handshake deadline after opening the connection.
	if err := s.wire.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
		s.close()
		return nil, err
	}
	s.ch, err = s.conn.Channel()
	if err == nil {
		err = s.topology()
	}
	if err != nil {
		s.close()
		return nil, err
	}
	return s, nil
}

func (s *session) topology() error {
	if err := s.ch.ExchangeDeclare(exchange, "direct", true, false, false, false, nil); err != nil {
		return err
	}
	for _, route := range []string{events.Webhook, events.Email, events.Webhook + ".DLQ", events.Email + ".DLQ"} {
		var args amqp.Table
		if route == events.Webhook || route == events.Email {
			args = amqp.Table{"x-dead-letter-exchange": exchange, "x-dead-letter-routing-key": route + ".DLQ"}
		}
		if _, err := s.ch.QueueDeclare(queueName(route), true, false, false, false, args); err != nil {
			return err
		}
		if err := s.ch.QueueBind(queueName(route), route, exchange, false, nil); err != nil {
			return err
		}
	}
	return nil
}

func queueName(route string) string { return "hookrelay." + route }

func (s *session) close() {
	_ = s.wire.Close()
}

type Publisher struct {
	Address string
	session *session
	returns <-chan amqp.Return
}

func (p *Publisher) Close() {
	if p.session != nil {
		p.session.close()
		p.session = nil
	}
}

func (p *Publisher) Publish(ctx context.Context, msg events.Envelope) (err error) {
	if p.session == nil {
		s, err := connect(ctx, p.Address)
		if err != nil {
			return err
		}
		p.session = s
		if err := s.ch.Confirm(false); err != nil {
			p.Close()
			return err
		}
		p.returns = s.ch.NotifyReturn(make(chan amqp.Return, 1))
		if err := s.wire.SetDeadline(time.Time{}); err != nil {
			p.Close()
			return err
		}
	}
	defer func() {
		if err != nil {
			p.Close()
		}
	}()
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	deadline, _ := ctx.Deadline()
	s := p.session
	if err := s.wire.SetWriteDeadline(deadline); err != nil {
		return err
	}
	body, err := json.Marshal(msg)
	if err != nil {
		return err
	}
	confirm, err := s.ch.PublishWithDeferredConfirmWithContext(ctx, exchange, msg.Route, true, false, amqp.Publishing{
		ContentType: "application/json", DeliveryMode: amqp.Persistent, CorrelationId: msg.TraceID,
		MessageId: msg.DeliveryID, Body: body,
	})
	if err != nil {
		return err
	}
	if err := s.wire.SetWriteDeadline(time.Time{}); err != nil {
		return err
	}
	ack, err := confirm.WaitContext(ctx)
	if err != nil {
		return err
	}
	if !ack {
		return errors.New("RabbitMQ rejected publication")
	}
	// RabbitMQ emits basic.return before its confirmation for an unroutable mandatory publish.
	select {
	case <-p.returns:
		return errors.New("RabbitMQ publication was unroutable or channel closed")
	default:
		return nil
	}
}

func sleep(ctx context.Context, delay time.Duration) bool {
	t := time.NewTimer(delay)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}
