package q2filter

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"trabajo-final-distribuidos/common/messageprotocol/inner"
	"trabajo-final-distribuidos/common/middleware"
	"trabajo-final-distribuidos/common/resultpublisher"
	"trabajo-final-distribuidos/common/shutdown"
)

const (
	articleSectionsQueueName = "article_sections"
	imageDownloadsQueueName  = "image_downloads"
)

type FilterConfig struct {
	MOMHost       string
	MOMPort       int
	FilterID      int
	Prefetch      int
	FetcherAmount int
}

type Filter struct {
	id                int
	articlesQueue     middleware.Middleware
	downloadsQueues   []middleware.Middleware
	manifestPublisher manifestPublisher
}

type manifestPublisher interface {
	Publish(clientID string, msg middleware.Message) error
	Close() error
}

func NewFilter(config FilterConfig) (*Filter, error) {
	if config.FetcherAmount < 1 {
		return nil, fmt.Errorf("Q2_FETCHER_AMOUNT must be positive")
	}
	if config.FilterID < 0 || config.Prefetch < 1 || config.Prefetch > 65535 {
		return nil, fmt.Errorf("invalid Q2 filter identity or prefetch")
	}
	settings := middleware.ConnSettings{Hostname: config.MOMHost, Port: config.MOMPort}
	manifestPublisher := resultpublisher.NewConfirmed(settings, middleware.DefaultConfirmTimeout)
	articlesQueue, err := middleware.CreateQueueWithPrefetchAndRetry(articleSectionsQueueName, settings, config.Prefetch)
	if err != nil {
		return nil, errors.Join(err, manifestPublisher.Close())
	}
	filter := &Filter{id: config.FilterID, articlesQueue: articlesQueue, manifestPublisher: manifestPublisher}
	for id := 0; id < config.FetcherAmount; id++ {
		queueName := imageDownloadsQueueName
		if config.FetcherAmount > 1 {
			queueName = fmt.Sprintf("%s_%d", imageDownloadsQueueName, id)
		}
		queue, err := middleware.CreateConfirmedQueueWithRetry(queueName, settings, middleware.DefaultConfirmTimeout)
		if err != nil {
			return nil, errors.Join(err, filter.closeDownloads(), manifestPublisher.Close(), articlesQueue.Close())
		}
		filter.downloadsQueues = append(filter.downloadsQueues, queue)
	}
	return filter, nil
}

func (filter *Filter) closeDownloads() error {
	var err error
	for _, queue := range filter.downloadsQueues {
		err = errors.Join(err, queue.Close())
	}
	return err
}

func (filter *Filter) Run() (runErr error) {
	defer func() {
		runErr = errors.Join(runErr, filter.closeDownloads(), filter.manifestPublisher.Close(), filter.articlesQueue.Close())
	}()
	ctx, cancel := context.WithCancel(context.Background())
	shutdown.OnSignal(cancel)
	finished, stopped := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(stopped)
		<-ctx.Done()
		ticker := time.NewTicker(100 * time.Millisecond)
		defer ticker.Stop()
		for {
			// Reintenta si la cancelación llegó antes de registrar un consumidor
			_ = filter.articlesQueue.StopConsuming()
			select {
			case <-finished:
				return
			case <-ticker.C:
			}
		}
	}()
	defer func() { cancel(); close(finished); <-stopped }()

	var err error
	var processingErr error
	if ctx.Err() == nil {
		slog.Info("Consuming articles from RabbitMQ...", "queue", articleSectionsQueueName, "filterID", filter.id)
		err = filter.articlesQueue.StartConsuming(func(msg middleware.Message, ack func(), nack func()) {
			if processingErr != nil || ctx.Err() != nil {
				nack()
				return
			}
			if processingErr = filter.handleMessage(msg); processingErr != nil {
				slog.Error("While handling gateway message", "err", processingErr)
				cancel()
				nack()
				return
			}
			ack()
		})
	}
	cancel()
	if errors.Is(err, context.Canceled) {
		err = nil
	}
	return errors.Join(processingErr, err)
}

func (filter *Filter) handleMessage(msg middleware.Message) error {
	articleMsg, err := inner.DeserializeQ2Articles(&msg)
	if err != nil {
		return err
	}
	if strings.TrimSpace(articleMsg.ClientID) == "" {
		return fmt.Errorf("Q2 articles message has no client_id")
	}

	switch articleMsg.Type {
	case inner.MsgData:
		if articleMsg.BatchID == 0 {
			return fmt.Errorf("Q2 data requires batch_id")
		}
		return filter.handleArticlesMessage(articleMsg)
	case inner.MsgEOF:
		if articleMsg.BatchID != 0 || len(articleMsg.Records) != 0 {
			return fmt.Errorf("Q2 EOF requires no batch_id or articles")
		}
		slog.Debug("Ignoring legacy Q2 input EOF", "clientID", articleMsg.ClientID)
		return nil
	default:
		return fmt.Errorf("unexpected Q2 articles message type: %d", articleMsg.Type)
	}
}
