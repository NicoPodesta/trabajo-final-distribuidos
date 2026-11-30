package q3vocabularyjoin

import (
	"fmt"
	"log/slog"

	"trabajo-final-distribuidos/common/messageprotocol/inner"
	"trabajo-final-distribuidos/common/result"
	"trabajo-final-distribuidos/common/watermark"
)

type wordPresence struct {
	english bool
	french  bool
	sent    bool
}

type clientVocabulary struct {
	words          map[string]*wordPresence
	seen           *watermark.Watermark
	totalBatches   uint64
	totalKnown     bool
	highestBatchID uint64
}

func newClientVocabulary() *clientVocabulary {
	return &clientVocabulary{
		words: make(map[string]*wordPresence),
		seen:  watermark.New(),
	}
}

func (state *clientVocabulary) hasBatch(batchID uint64) bool {
	return state.seen.Seen(batchID - 1)
}

func (state *clientVocabulary) addBatch(batchID uint64) {
	state.seen.Add(batchID - 1)
	if batchID > state.highestBatchID {
		state.highestBatchID = batchID
	}
}

func (state *clientVocabulary) setTotal(totalBatches uint64) error {
	if state.totalKnown {
		if state.totalBatches != totalBatches {
			return fmt.Errorf("contradictory Q3 total_batches: got %d after %d", totalBatches, state.totalBatches)
		}
		return nil
	}
	if state.highestBatchID > totalBatches {
		return fmt.Errorf("Q3 batch_id %d exceeds total_batches %d", state.highestBatchID, totalBatches)
	}
	state.totalBatches = totalBatches
	state.totalKnown = true
	return nil
}

func (state *clientVocabulary) complete() bool {
	return state.totalKnown && state.seen.Contiguous() == state.totalBatches
}

func (join *VocabularyJoin) client(clientID string) *clientVocabulary {
	state := join.clients[clientID]
	if state == nil {
		state = newClientVocabulary()
		join.clients[clientID] = state
	}
	return state
}

func (join *VocabularyJoin) addVocabulary(clientID string, batchID uint64, records []inner.VocabularyItem) error {
	if batchID == 0 {
		return fmt.Errorf("Q3 vocabulary data of client %s has no batch_id", clientID)
	}
	if _, closed := join.closedClients[clientID]; closed {
		return nil
	}
	state := join.client(clientID)
	if state.totalKnown && batchID > state.totalBatches {
		return fmt.Errorf("Q3 batch_id %d exceeds total_batches %d", batchID, state.totalBatches)
	}
	if state.hasBatch(batchID) {
		return join.finishIfReady(clientID, state)
	}
	for _, record := range records {
		if record.Word == "" || (record.Language != "en" && record.Language != "fr") {
			return fmt.Errorf("invalid Q3 vocabulary item: %+v", record)
		}
	}

	var matches []result.Q3Result
	selectedWords := make(map[string]struct{})
	for _, record := range records {
		presence := state.words[record.Word]
		if presence == nil {
			presence = &wordPresence{}
			state.words[record.Word] = presence
		}
		if record.Language == "en" {
			presence.english = true
		} else {
			presence.french = true
		}
		if !presence.english || !presence.french || presence.sent {
			continue
		}
		if _, selected := selectedWords[record.Word]; selected {
			continue
		}
		selectedWords[record.Word] = struct{}{}
		matches = append(matches, result.Q3Result{Word: record.Word})
	}
	if len(matches) > 0 {
		if err := join.publishResults(clientID, batchID, matches); err != nil {
			return err
		}
		for _, match := range matches {
			state.words[match.Word].sent = true
		}
	}

	state.addBatch(batchID)
	return join.finishIfReady(clientID, state)
}

func (join *VocabularyJoin) handleEndOfInput(clientID string, totalBatches uint64) error {
	if closedTotal, closed := join.closedClients[clientID]; closed {
		if closedTotal != totalBatches {
			return fmt.Errorf("contradictory Q3 total_batches: got %d after %d", totalBatches, closedTotal)
		}
		return nil
	}
	state := join.client(clientID)
	if err := state.setTotal(totalBatches); err != nil {
		return err
	}
	return join.finishIfReady(clientID, state)
}

func (join *VocabularyJoin) finishIfReady(clientID string, state *clientVocabulary) error {
	if !state.complete() {
		return nil
	}
	if err := join.publishEOF(clientID); err != nil {
		return err
	}
	slog.Info("Published Q3 EOF", "clientID", clientID, "batches", state.totalBatches, "distinctWords", len(state.words))
	delete(join.clients, clientID)
	join.closedClients[clientID] = state.totalBatches
	return nil
}
