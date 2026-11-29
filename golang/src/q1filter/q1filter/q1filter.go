package q1filter

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"trabajo-final-distribuidos/common/control"
	"trabajo-final-distribuidos/common/messageprotocol/inner"
	"trabajo-final-distribuidos/common/middleware"
	"trabajo-final-distribuidos/common/resultpublisher"
	"trabajo-final-distribuidos/common/shutdown"
	"trabajo-final-distribuidos/common/tombstone"
)

const (
	articlesQueueName           = "article_dates"
	resultPublishConfirmTimeout = 10 * time.Second
)

type FilterConfig struct {
	MOMHost      string
	MOMPort      int
	FilterID     int
	FilterAmount int
	DataDir      string
	TombstoneTTL time.Duration
	Prefetch     int
}

type Filter struct {
	settings         middleware.ConnSettings
	id               int
	articlesQueue    middleware.Middleware
	resultsPublisher *resultpublisher.Publisher
	tombstones       *tombstone.Set
	mu               sync.Mutex
	markError        func(error)
}

func NewFilter(config FilterConfig, markError func(error)) (*Filter, error) {
	if config.FilterAmount < 1 || config.FilterID < 0 || config.FilterID >= config.FilterAmount || config.Prefetch < 1 || config.Prefetch > 65535 {
		return nil, fmt.Errorf("invalid Q1 filter identity, amount or prefetch")
	}
	if strings.TrimSpace(config.DataDir) == "" {
		return nil, fmt.Errorf("DATA_DIR must not be empty")
	}
	if err := os.MkdirAll(config.DataDir, 0o755); err != nil {
		return nil, fmt.Errorf("creating Q1 data directory %q: %w", config.DataDir, err)
	}
	tombstones, err := tombstone.Open(filepath.Join(config.DataDir, "tombstones.log"), config.TombstoneTTL)
	if err != nil {
		return nil, err
	}
	settings := middleware.ConnSettings{Hostname: config.MOMHost, Port: config.MOMPort}
	articlesQueue, err := middleware.CreateQueueWithPrefetchAndRetry(articlesQueueName, settings, config.Prefetch)
	if err != nil {
		_ = tombstones.Close()
		return nil, err
	}
	return &Filter{
		settings:         settings,
		id:               config.FilterID,
		articlesQueue:    articlesQueue,
		resultsPublisher: resultpublisher.NewConfirmed(settings, resultPublishConfirmTimeout),
		tombstones:       tombstones,
		markError:        markError,
	}, nil
}

func (filter *Filter) Run() error {
	defer func() {
		if err := filter.articlesQueue.Close(); err != nil {
			slog.Error("While closing Q1 articles queue", "err", err)
		}
	}()
	defer func() {
		if err := filter.resultsPublisher.Close(); err != nil {
			slog.Error("While closing results publishers", "err", err)
		}
	}()
	defer func() {
		if err := filter.tombstones.Close(); err != nil {
			slog.Error("While closing Q1 tombstones", "err", err)
		}
	}()

	controlListener, err := control.Start(filter.settings, fmt.Sprintf("q1_filter_%d", filter.id), filter.forget, filter.markError)
	if err != nil {
		return err
	}
	defer func() {
		if err := controlListener.Close(); err != nil {
			slog.Error("While closing Q1 control listener", "err", err)
		}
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
			// Reintenta si la cancelación llegó antes de registrar un consumidor.
			_ = filter.articlesQueue.StopConsuming()
			select {
			case <-finished:
				return
			case <-ticker.C:
			}
		}
	}()
	defer func() { cancel(); close(finished); <-stopped }()

	var processingErr error
	if ctx.Err() == nil {
		slog.Info("Consuming articles from RabbitMQ...", "queue", articlesQueueName, "filterID", filter.id)
		err = filter.articlesQueue.StartConsuming(func(msg middleware.Message, ack func(), nack func()) {
			if processingErr != nil || ctx.Err() != nil {
				nack()
				return
			}
			if processingErr = filter.handleGatewayMessage(msg); processingErr != nil {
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

func (filter *Filter) handleGatewayMessage(msg middleware.Message) error {
	articleMsg, err := inner.DeserializeQ1Articles(&msg)
	if err != nil {
		return err
	}
	if strings.TrimSpace(articleMsg.ClientID) == "" {
		return fmt.Errorf("Q1 articles message has no client_id")
	}

	filter.mu.Lock()
	defer filter.mu.Unlock()
	if filter.tombstones.Has(articleMsg.ClientID) {
		slog.Debug("Discarding Q1 message of a finished client", "clientID", articleMsg.ClientID)
		return nil
	}

	switch articleMsg.Type {
	case inner.MsgData:
		if articleMsg.BatchID == 0 || articleMsg.TotalBatches != nil {
			return fmt.Errorf("Q1 data requires batch_id and must not contain total_batches")
		}
		return filter.handleArticlesMessage(articleMsg)
	case inner.MsgEOF:
		if articleMsg.BatchID != 0 || articleMsg.TotalBatches == nil || len(articleMsg.Records) != 0 {
			return fmt.Errorf("Q1 EOF requires total_batches and no batch_id or articles")
		}
		slog.Debug("Ignoring legacy Q1 input EOF", "clientID", articleMsg.ClientID, "totalBatches", *articleMsg.TotalBatches)
		return nil
	default:
		return fmt.Errorf("unexpected Q1 message type: %d", articleMsg.Type)
	}
}

func (filter *Filter) forget(clientID string) error {
	filter.mu.Lock()
	defer filter.mu.Unlock()
	return filter.tombstones.Add(clientID)
}
