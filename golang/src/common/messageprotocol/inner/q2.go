package inner

import (
	"encoding/json"
	"fmt"
	"strconv"
	"strings"

	"trabajo-final-distribuidos/common/middleware"
	"trabajo-final-distribuidos/common/result"
)

type Q2ArticleItem struct {
	Language     string   `json:"language"`
	Name         string   `json:"name"`
	Url          string   `json:"url"`
	DateModified uint32   `json:"date_modified"`
	Image        string   `json:"image"`
	Sections     []string `json:"sections"`
}

type Q2ArticlesMessage struct {
	Type         MsgType         `json:"type"`
	ClientID     string          `json:"client_id"`
	BatchID      uint64          `json:"batch_id,omitempty"`
	Records      []Q2ArticleItem `json:"records,omitempty"`
	TotalBatches *uint64         `json:"total_batches,omitempty"`
}

type Q2ManifestMessage struct {
	ResultHeader
	RequestIDs []string `json:"request_ids"`
}

type Q2ResultsMessage = ResultsMessage[result.Q2Result]

func (m *Q2ArticlesMessage) IsEOF() bool {
	return m.Type == MsgEOF
}

func NewQ2ArticlesMessage(clientID string, batchID uint64, records []Q2ArticleItem) *Q2ArticlesMessage {
	return &Q2ArticlesMessage{
		Type:     MsgData,
		ClientID: clientID,
		BatchID:  batchID,
		Records:  records,
	}
}

func NewQ2ArticlesEOF(clientID string) *Q2ArticlesMessage {
	return &Q2ArticlesMessage{
		Type:     MsgEOF,
		ClientID: clientID,
	}
}

func (m *Q2ArticlesMessage) Serialize() (*middleware.Message, error) {
	body, err := json.Marshal(m)
	if err != nil {
		return nil, err
	}
	return &middleware.Message{Body: string(body)}, nil
}

func SerializeQ2Articles(clientID string, batchID uint64, records []Q2ArticleItem) (*middleware.Message, error) {
	return NewQ2ArticlesMessage(clientID, batchID, records).Serialize()
}

func SerializeQ2ArticlesEOF(clientID string) (*middleware.Message, error) {
	return NewQ2ArticlesEOF(clientID).Serialize()
}

func SerializeQ2ArticlesCountedEOF(clientID string, totalBatches uint64) (*middleware.Message, error) {
	msg := NewQ2ArticlesEOF(clientID)
	msg.TotalBatches = &totalBatches
	return msg.Serialize()
}

func DeserializeQ2Articles(message *middleware.Message) (*Q2ArticlesMessage, error) {
	var msg Q2ArticlesMessage
	if err := json.Unmarshal([]byte(message.Body), &msg); err != nil {
		return nil, err
	}
	return &msg, nil
}

// Manifest

func NewQ2ManifestMessage(clientID string, batchID uint64, requestIDs []string) *Q2ManifestMessage {
	return &Q2ManifestMessage{
		ResultHeader: ResultHeader{
			Type:     MsgManifest,
			ClientID: clientID,
			QueryID:  Q2,
			BatchID:  batchID,
		},
		RequestIDs: append([]string{}, requestIDs...),
	}
}

func (m *Q2ManifestMessage) validate() error {
	if m == nil {
		return fmt.Errorf("nil Q2 manifest message")
	}
	if m.Type != MsgManifest || m.QueryID != Q2 {
		return fmt.Errorf("expected Q2 manifest header, got type=%d query_id=%d", m.Type, m.QueryID)
	}
	if strings.TrimSpace(m.ClientID) == "" {
		return fmt.Errorf("Q2 manifest message requires client_id")
	}
	if m.BatchID == 0 {
		return fmt.Errorf("Q2 manifest message requires batch_id greater than zero")
	}
	if m.FilterID != nil || m.FetcherID != nil {
		return fmt.Errorf("Q2 manifest message must not include filter_id or fetcher_id")
	}
	if m.RequestIDs == nil {
		return fmt.Errorf("Q2 manifest message requires request_ids")
	}

	seen := make(map[string]struct{}, len(m.RequestIDs))
	for _, requestID := range m.RequestIDs {
		if err := validateQ2ManifestRequestID(m.BatchID, requestID); err != nil {
			return err
		}
		if _, exists := seen[requestID]; exists {
			return fmt.Errorf("Q2 manifest message contains duplicate request_id %q", requestID)
		}
		seen[requestID] = struct{}{}
	}
	return nil
}

func validateQ2ManifestRequestID(batchID uint64, requestID string) error {
	parts := strings.Split(requestID, ":")
	if len(parts) != 2 {
		return fmt.Errorf("Q2 manifest request_id %q must have format <batch_id>:<index>", requestID)
	}

	requestBatchID, err := strconv.ParseUint(parts[0], 10, 64)
	if err != nil {
		return fmt.Errorf("invalid Q2 manifest request_id %q: %w", requestID, err)
	}
	index, err := strconv.ParseUint(parts[1], 10, 64)
	if err != nil {
		return fmt.Errorf("invalid Q2 manifest request_id %q: %w", requestID, err)
	}

	canonical := strconv.FormatUint(batchID, 10) + ":" + strconv.FormatUint(index, 10)
	if requestBatchID != batchID || requestID != canonical {
		return fmt.Errorf("Q2 manifest request_id %q is not canonical for batch %d", requestID, batchID)
	}
	return nil
}

func (m *Q2ManifestMessage) Serialize() (*middleware.Message, error) {
	if err := m.validate(); err != nil {
		return nil, err
	}
	body, err := json.Marshal(m)
	if err != nil {
		return nil, err
	}
	return &middleware.Message{Body: string(body)}, nil
}

func SerializeQ2Manifest(clientID string, batchID uint64, requestIDs []string) (*middleware.Message, error) {
	return NewQ2ManifestMessage(clientID, batchID, requestIDs).Serialize()
}

func DeserializeQ2Manifest(message *middleware.Message) (*Q2ManifestMessage, error) {
	if message == nil {
		return nil, fmt.Errorf("nil Q2 manifest middleware message")
	}
	var msg Q2ManifestMessage
	if err := json.Unmarshal([]byte(message.Body), &msg); err != nil {
		return nil, err
	}
	if err := msg.validate(); err != nil {
		return nil, err
	}
	return &msg, nil
}


// Results

func NewQ2ResultsMessage(clientID string, records []result.Q2Result) *Q2ResultsMessage {
	return NewResultsMessage(Q2, clientID, records)
}

func NewQ2ResultsEOF(clientID string) *Q2ResultsMessage {
	return NewResultsEOF[result.Q2Result](Q2, clientID)
}

func SerializeQ2Results(clientID string, records []result.Q2Result) (*middleware.Message, error) {
	return NewQ2ResultsMessage(clientID, records).Serialize()
}

func SerializeQ2ResultsEOF(clientID string) (*middleware.Message, error) {
	return NewQ2ResultsEOF(clientID).Serialize()
}

func SerializeQ2ResultsFetcherEOF(clientID string, fetcherID int) (*middleware.Message, error) {
	msg := NewQ2ResultsEOF(clientID)
	msg.FetcherID = &fetcherID
	return msg.Serialize()
}

func DeserializeQ2Results(message *middleware.Message) (*Q2ResultsMessage, error) {
	return deserializeResults[result.Q2Result](message)
}
