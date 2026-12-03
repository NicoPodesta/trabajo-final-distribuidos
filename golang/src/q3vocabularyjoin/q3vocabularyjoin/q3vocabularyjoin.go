package q3vocabularyjoin

import (
	"fmt"
	"log/slog"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"trabajo-final-distribuidos/common/messageprotocol/inner"
	"trabajo-final-distribuidos/common/middleware"
	"trabajo-final-distribuidos/common/resultpublisher"
	"trabajo-final-distribuidos/common/tombstone"
	"trabajo-final-distribuidos/common/wal"
)

const (
	vocabularyQueuePrefix = "vocabulary_"

	kindQ3Input           byte = 1
	kindQ3ResultConfirmed byte = 2
	kindQ3EOFConfirmed    byte = 3
)

type VocabularyJoinConfig struct {
	MOMHost          string
	MOMPort          int
	DataDir          string
	TombstoneTTL     time.Duration
	JoinID           int
	Prefetch         int
	SnapshotInterval int
}

type q3ResultPublisher interface {
	Publish(clientID string, msg middleware.Message) error
	Close() error
}

type VocabularyJoin struct {
	settings            middleware.ConnSettings
	vocabularyQueue     middleware.Middleware
	queueName           string
	joinID              int
	resultsPublisher    q3ResultPublisher
	outputStore         *wal.Store
	tombstones          *tombstone.Set
	clients             map[string]*clientVocabulary
	inputsSinceSnapshot map[string]int
	snapshotInterval    int
	mu                  sync.Mutex
	markError           func(error)
}

func NewVocabularyJoin(config VocabularyJoinConfig, markError func(error)) (*VocabularyJoin, error) {
	if markError == nil {
		markError = func(error) {}
	}
	if strings.TrimSpace(config.DataDir) == "" {
		return nil, fmt.Errorf("DATA_DIR must not be empty")
	}
	outputStore, err := wal.Open(filepath.Join(config.DataDir, "wal"))
	if err != nil {
		return nil, err
	}
	tombstones, err := tombstone.Open(filepath.Join(config.DataDir, "tombstones.log"), config.TombstoneTTL)
	if err != nil {
		_ = outputStore.Close()
		return nil, err
	}
	settings := middleware.ConnSettings{Hostname: config.MOMHost, Port: config.MOMPort}
	queueName := fmt.Sprintf("%s%d", vocabularyQueuePrefix, config.JoinID)
	queue, err := middleware.CreateQueueWithPrefetchAndRetry(queueName, settings, config.Prefetch)
	if err != nil {
		_ = tombstones.Close()
		_ = outputStore.Close()
		return nil, err
	}
	return &VocabularyJoin{
		settings:            settings,
		vocabularyQueue:     queue,
		queueName:           queueName,
		joinID:              config.JoinID,
		resultsPublisher:    resultpublisher.NewConfirmed(settings, middleware.DefaultConfirmTimeout),
		outputStore:         outputStore,
		tombstones:          tombstones,
		clients:             make(map[string]*clientVocabulary),
		inputsSinceSnapshot: make(map[string]int),
		snapshotInterval:    config.SnapshotInterval,
		markError:           markError,
	}, nil
}

func (join *VocabularyJoin) handleMessage(msg middleware.Message) error {
	vocabularyMsg, err := decodeVocabularyMessage(msg)
	if err != nil {
		return err
	}

	join.mu.Lock()
	defer join.mu.Unlock()
	if join.tombstones.Has(vocabularyMsg.ClientID) {
		slog.Debug("Discarding Q3 vocabulary message of a finished client", "clientID", vocabularyMsg.ClientID)
		return nil
	}

	switch vocabularyMsg.Type {
	case inner.MsgData:
		return join.addVocabulary(msg, vocabularyMsg.ClientID, vocabularyMsg.BatchID, vocabularyMsg.Records)
	case inner.MsgEOF:
		return join.handleEndOfInput(msg, vocabularyMsg.ClientID, *vocabularyMsg.TotalBatches)
	default:
		return fmt.Errorf("unexpected Q3 vocabulary message type: %d", vocabularyMsg.Type)
	}
}

func decodeVocabularyMessage(msg middleware.Message) (*inner.VocabularyMessage, error) {
	vocabularyMsg, err := inner.DeserializeVocabulary(&msg)
	if err != nil {
		return nil, err
	}
	if strings.TrimSpace(vocabularyMsg.ClientID) == "" {
		return nil, fmt.Errorf("Q3 vocabulary message has no client_id")
	}

	switch vocabularyMsg.Type {
	case inner.MsgData:
		if vocabularyMsg.BatchID == 0 {
			return nil, fmt.Errorf("Q3 vocabulary data of client %s has no batch_id", vocabularyMsg.ClientID)
		}
		if vocabularyMsg.TotalBatches != nil {
			return nil, fmt.Errorf("Q3 vocabulary data of client %s has total_batches", vocabularyMsg.ClientID)
		}
		for _, record := range vocabularyMsg.Records {
			if record.Word == "" || (record.Language != "en" && record.Language != "fr") {
				return nil, fmt.Errorf("invalid Q3 vocabulary item: %+v", record)
			}
		}
	case inner.MsgEOF:
		if vocabularyMsg.TotalBatches == nil {
			return nil, fmt.Errorf("Q3 vocabulary EOF of client %s has no total_batches", vocabularyMsg.ClientID)
		}
		if vocabularyMsg.BatchID != 0 || len(vocabularyMsg.Records) != 0 {
			return nil, fmt.Errorf("Q3 vocabulary EOF of client %s contains data", vocabularyMsg.ClientID)
		}
	default:
		return nil, fmt.Errorf("unexpected Q3 vocabulary message type: %d", vocabularyMsg.Type)
	}
	return vocabularyMsg, nil
}
