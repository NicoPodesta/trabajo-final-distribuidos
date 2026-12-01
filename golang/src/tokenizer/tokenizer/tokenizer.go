package tokenizer

import (
	"fmt"
	"log/slog"
	"strings"
	"sync"

	"trabajo-final-distribuidos/common/messageprotocol/inner"
	"trabajo-final-distribuidos/common/middleware"
	"trabajo-final-distribuidos/common/shutdown"
)

const (
	abstractsQueueName          = "abstracts"
	wordCountsQueuePrefix       = "word_counts_"
	vocabularyQueuePrefix       = "vocabulary_"
	historicalCountsQueuePrefix = "historical_counts_"
	recentArticlesQueueName     = "recent_articles"
	progressLogInterval         = 1000
)

type TokenizerConfig struct {
	MOMHost              string
	MOMPort              int
	WordCounterAmount    int
	AvgPartialAmount     int
	VocabularyJoinAmount int
	Prefetch             int
}

type Tokenizer struct {
	conns                  *middleware.Connections
	abstractsQueue         middleware.Middleware
	wordCountsQueues       []middleware.Middleware
	vocabularyQueues       []middleware.Middleware
	historicalCountsQueues []middleware.Middleware
	recentArticlesQueue    middleware.Middleware
	mu                     sync.Mutex
	received               int
	markError              func(error)
}

func NewTokenizer(config TokenizerConfig, markError func(error)) (tokenizer *Tokenizer, err error) {
	conns := middleware.NewConnections(middleware.ConnSettings{Hostname: config.MOMHost, Port: config.MOMPort})
	defer func() {
		if err != nil {
			conns.Close()
		}
	}()

	abstractsQueue, err := conns.QueueWithPrefetch(abstractsQueueName, config.Prefetch)
	if err != nil {
		return nil, err
	}

	wordCountsQueues, err := conns.ConfirmedQueues(wordCountsQueuePrefix, config.WordCounterAmount)
	if err != nil {
		return nil, err
	}

	vocabularyQueues, err := conns.ConfirmedQueues(vocabularyQueuePrefix, config.VocabularyJoinAmount)
	if err != nil {
		return nil, err
	}

	historicalCountsQueues, err := conns.ConfirmedQueues(historicalCountsQueuePrefix, config.AvgPartialAmount)
	if err != nil {
		return nil, err
	}

	recentArticlesQueue, err := conns.ConfirmedQueue(recentArticlesQueueName)
	if err != nil {
		return nil, err
	}

	return &Tokenizer{
		conns:                  conns,
		abstractsQueue:         abstractsQueue,
		wordCountsQueues:       wordCountsQueues,
		vocabularyQueues:       vocabularyQueues,
		historicalCountsQueues: historicalCountsQueues,
		recentArticlesQueue:    recentArticlesQueue,
		markError:              markError,
	}, nil
}

func (tokenizer *Tokenizer) Run() error {
	defer tokenizer.conns.Close()

	shutdown.OnSignal(func() {
		_ = tokenizer.abstractsQueue.StopConsuming()
	})

	slog.Info("Consuming abstracts from RabbitMQ...", "queue", abstractsQueueName)
	return tokenizer.abstractsQueue.StartConsuming(func(msg middleware.Message, ack func(), nack func()) {
		if err := tokenizer.handleGatewayMessage(msg); err != nil {
			tokenizer.markError(err)
			return
		}
		ack()
	})
}

func (tokenizer *Tokenizer) handleGatewayMessage(msg middleware.Message) error {
	abstractMsg, err := inner.DeserializeAbstracts(&msg)
	if err != nil {
		slog.Error("Discarding invalid abstracts message", "err", err)
		return nil
	}

	if abstractMsg.IsEOF() {
		if strings.TrimSpace(abstractMsg.ClientID) == "" {
			slog.Error("Discarding end of input without client_id")
			return nil
		}
		slog.Info("Received end of input", "clientID", abstractMsg.ClientID, "totalBatches", abstractMsg.TotalBatches)
		tokenizer.mu.Lock()
		err := tokenizer.publishEOF(abstractMsg.ClientID, abstractMsg.TotalBatches)
		tokenizer.mu.Unlock()
		if err != nil {
			return fmt.Errorf("publishing end of input of client %s: %w", abstractMsg.ClientID, err)
		}
		return nil
	}

	if abstractMsg.BatchID == 0 {
		slog.Error("Discarding abstracts without batch_id", "clientID", abstractMsg.ClientID)
		return nil
	}

	tokenizer.mu.Lock()
	result := tokenizeBatch(abstractMsg.Records)
	tokenizer.logProgress(abstractMsg.ClientID, len(abstractMsg.Records))
	err = tokenizer.publish(abstractMsg.ClientID, abstractMsg.BatchID, result)
	tokenizer.mu.Unlock()
	if err != nil {
		return err
	}

	return nil
}

func (tokenizer *Tokenizer) logProgress(clientID string, processed int) {
	previous := tokenizer.received
	tokenizer.received += processed
	if tokenizer.received/progressLogInterval > previous/progressLogInterval {
		slog.Info("Tokenized abstracts", "clientID", clientID, "abstracts", tokenizer.received)
	}
}
