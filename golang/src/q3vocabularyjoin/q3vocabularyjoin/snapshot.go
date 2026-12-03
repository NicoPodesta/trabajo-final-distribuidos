package q3vocabularyjoin

import (
	"encoding/json"
	"fmt"
	"log/slog"

	"trabajo-final-distribuidos/common/wal"
	"trabajo-final-distribuidos/common/watermark"
)

type savedWordPresence struct {
	English bool `json:"english"`
	French  bool `json:"french"`
	Sent    bool `json:"sent"`
}

type savedClientVocabulary struct {
	Words          map[string]savedWordPresence `json:"words"`
	Seen           watermark.State              `json:"seen"`
	TotalBatches   uint64                       `json:"total_batches"`
	TotalKnown     bool                         `json:"total_known"`
	HighestBatchID uint64                       `json:"highest_batch_id"`
}

func (state *clientVocabulary) marshal() ([]byte, error) {
	words := make(map[string]savedWordPresence, len(state.words))
	for word, presence := range state.words {
		words[word] = savedWordPresence{English: presence.english, French: presence.french, Sent: presence.sent}
	}
	return json.Marshal(savedClientVocabulary{
		Words:          words,
		Seen:           state.seen.Snapshot(),
		TotalBatches:   state.totalBatches,
		TotalKnown:     state.totalKnown,
		HighestBatchID: state.highestBatchID,
	})
}

func unmarshalClientVocabulary(data []byte) (*clientVocabulary, error) {
	var saved savedClientVocabulary
	if err := json.Unmarshal(data, &saved); err != nil {
		return nil, fmt.Errorf("decoding client vocabulary: %w", err)
	}
	state := newClientVocabulary()
	state.seen = watermark.FromState(saved.Seen)
	state.totalBatches = saved.TotalBatches
	state.totalKnown = saved.TotalKnown
	state.highestBatchID = saved.HighestBatchID
	for word, presence := range saved.Words {
		state.words[word] = &wordPresence{english: presence.English, french: presence.French, sent: presence.Sent}
	}
	return state, nil
}

func (join *VocabularyJoin) maybeSnapshot(clientID string, state *clientVocabulary, log *wal.Log) error {
	if join.snapshotInterval <= 0 {
		return nil
	}
	join.inputsSinceSnapshot[clientID]++
	if join.inputsSinceSnapshot[clientID] < join.snapshotInterval {
		return nil
	}
	if len(state.pendingResults) != 0 || len(state.pendingOrder) != 0 {
		return fmt.Errorf("snapshot of Q3 client %s has pending results", clientID)
	}
	data, err := state.marshal()
	if err != nil {
		return err
	}
	if err := log.SaveSnapshot(data); err != nil {
		return err
	}
	state.confirmedResults = make(map[uint64]struct{})
	join.inputsSinceSnapshot[clientID] = 0
	slog.Info("Saved Q3 WAL snapshot", "clientID", clientID, "bytes", len(data))
	return nil
}
