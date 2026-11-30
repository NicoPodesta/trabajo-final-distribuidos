package q3vocabularyjoin

import (
	"fmt"
	"strings"

	"trabajo-final-distribuidos/common/messageprotocol/inner"
	"trabajo-final-distribuidos/common/middleware"
	"trabajo-final-distribuidos/common/resultpublisher"
)

const vocabularyQueuePrefix = "vocabulary_"

type VocabularyJoinConfig struct {
	MOMHost  string
	MOMPort  int
	JoinID   int
	Prefetch int
}

type VocabularyJoin struct {
	vocabularyQueue  middleware.Middleware
	queueName        string
	joinID           int
	resultsPublisher *resultpublisher.Publisher
	clients          map[string]*clientVocabulary
	closedClients    map[string]uint64
}

func NewVocabularyJoin(config VocabularyJoinConfig) (*VocabularyJoin, error) {
	settings := middleware.ConnSettings{Hostname: config.MOMHost, Port: config.MOMPort}
	queueName := fmt.Sprintf("%s%d", vocabularyQueuePrefix, config.JoinID)
	queue, err := middleware.CreateQueueWithPrefetchAndRetry(queueName, settings, config.Prefetch)
	if err != nil {
		return nil, err
	}
	return &VocabularyJoin{
		vocabularyQueue:  queue,
		queueName:        queueName,
		joinID:           config.JoinID,
		resultsPublisher: resultpublisher.New(settings),
		clients:          make(map[string]*clientVocabulary),
		closedClients:    make(map[string]uint64),
	}, nil
}

func (join *VocabularyJoin) handleMessage(msg middleware.Message) error {
	vocabularyMsg, err := inner.DeserializeVocabulary(&msg)
	if err != nil {
		return err
	}
	if strings.TrimSpace(vocabularyMsg.ClientID) == "" {
		return fmt.Errorf("Q3 vocabulary message has no client_id")
	}

	switch vocabularyMsg.Type {
	case inner.MsgData:
		return join.addVocabulary(vocabularyMsg.ClientID, vocabularyMsg.BatchID, vocabularyMsg.Records)
	case inner.MsgEOF:
		if vocabularyMsg.TotalBatches == nil {
			return fmt.Errorf("Q3 vocabulary EOF of client %s has no total_batches", vocabularyMsg.ClientID)
		}
		return join.handleEndOfInput(vocabularyMsg.ClientID, *vocabularyMsg.TotalBatches)
	default:
		return fmt.Errorf("unexpected Q3 vocabulary message type: %d", vocabularyMsg.Type)
	}
}
