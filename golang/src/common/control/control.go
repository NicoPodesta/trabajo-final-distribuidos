package control

import (
	"log/slog"
	"time"

	"trabajo-final-distribuidos/common/messageprotocol/inner"
	"trabajo-final-distribuidos/common/middleware"
)

type Listener struct {
	consumer middleware.Middleware
	done     chan struct{}
}

func Declare(settings middleware.ConnSettings, replica string) error {
	queueName := inner.ControlQueueName(replica)
	return middleware.DeclareExchangeQueue(inner.ControlExchange, queueName, []string{inner.ControlRoutingKey}, settings)
}

func Start(settings middleware.ConnSettings, replica string, forget func(clientID string) error, markError func(error)) (*Listener, error) {
	queueName := inner.ControlQueueName(replica)
	keys := []string{inner.ControlRoutingKey}
	if err := Declare(settings, replica); err != nil {
		return nil, err
	}
	consumer, err := middleware.CreateExchangeConsumerWithQueue(inner.ControlExchange, keys, queueName, settings)
	if err != nil {
		return nil, err
	}

	listener := &Listener{consumer: consumer, done: make(chan struct{})}
	go func() {
		defer close(listener.done)
		slog.Info("Consuming control messages from RabbitMQ...", "queue", queueName)
		err := consumer.StartConsuming(func(msg middleware.Message, ack func(), nack func()) {
			kind, clientID, err := inner.DeserializeControl(msg)
			if err != nil {
				slog.Error("Discarding invalid control message", "queue", queueName, "err", err)
				ack()
				return
			}
			if err := forget(clientID); err != nil {
				markError(err)
				return
			}
			slog.Info("Cleaned client state", "clientID", clientID, "reason", kind)
			ack()
		})
		if err != nil {
			markError(err)
		}
	}()
	return listener, nil
}

func (listener *Listener) Close() error {
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		_ = listener.consumer.StopConsuming()
		select {
		case <-listener.done:
			return listener.consumer.Close()
		case <-ticker.C:
		}
	}
}
