package q3vocabularyjoin

import (
	"fmt"
	"log/slog"
	"sort"

	"trabajo-final-distribuidos/common/messageprotocol/inner"
	"trabajo-final-distribuidos/common/middleware"
	"trabajo-final-distribuidos/common/result"
	"trabajo-final-distribuidos/common/wal"
	"trabajo-final-distribuidos/common/watermark"
)

type wordPresence struct {
	english bool
	french  bool
	sent    bool
}

type clientVocabulary struct {
	words            map[string]*wordPresence
	seen             *watermark.Watermark
	totalBatches     uint64
	totalKnown       bool
	highestBatchID   uint64
	pendingResults   map[uint64][]result.Q3Result
	pendingOrder     []uint64
	confirmedResults map[uint64]struct{}
	eofConfirmed     bool
}

func newClientVocabulary() *clientVocabulary {
	return &clientVocabulary{
		words:            make(map[string]*wordPresence),
		seen:             watermark.New(),
		pendingResults:   make(map[uint64][]result.Q3Result),
		confirmedResults: make(map[uint64]struct{}),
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

func (state *clientVocabulary) validateTotal(totalBatches uint64) error {
	if state.totalKnown && state.totalBatches != totalBatches {
		return fmt.Errorf("contradictory Q3 total_batches: got %d after %d", totalBatches, state.totalBatches)
	}
	if state.highestBatchID > totalBatches {
		return fmt.Errorf("Q3 batch_id %d exceeds total_batches %d", state.highestBatchID, totalBatches)
	}
	return nil
}

func (state *clientVocabulary) setTotal(totalBatches uint64) error {
	if err := state.validateTotal(totalBatches); err != nil {
		return err
	}
	state.totalBatches = totalBatches
	state.totalKnown = true
	return nil
}

func (state *clientVocabulary) complete() bool {
	return state.totalKnown && state.seen.Contiguous() == state.totalBatches
}

func (state *clientVocabulary) applyBatch(batchID uint64, records []inner.VocabularyItem) {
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
	for _, match := range matches {
		state.words[match.Word].sent = true
	}
	state.addBatch(batchID)
	if len(matches) > 0 {
		state.pendingResults[batchID] = matches
		state.pendingOrder = append(state.pendingOrder, batchID)
	}
}

func (state *clientVocabulary) confirmResult(batchID uint64) error {
	if _, confirmed := state.confirmedResults[batchID]; confirmed {
		return fmt.Errorf("duplicated Q3 RESULT_CONFIRMED for batch_id %d", batchID)
	}
	if _, pending := state.pendingResults[batchID]; !pending {
		return fmt.Errorf("Q3 RESULT_CONFIRMED for batch_id %d without a pending result", batchID)
	}
	pendingIndex := -1
	for index, pendingBatchID := range state.pendingOrder {
		if pendingBatchID == batchID {
			pendingIndex = index
			break
		}
	}
	if pendingIndex < 0 {
		return fmt.Errorf("Q3 RESULT_CONFIRMED for batch_id %d without pending order", batchID)
	}
	delete(state.pendingResults, batchID)
	if pendingIndex == 0 {
		state.pendingOrder = state.pendingOrder[1:]
	} else {
		state.pendingOrder = append(state.pendingOrder[:pendingIndex], state.pendingOrder[pendingIndex+1:]...)
	}
	state.confirmedResults[batchID] = struct{}{}
	return nil
}

func (join *VocabularyJoin) client(clientID string) *clientVocabulary {
	state := join.clients[clientID]
	if state == nil {
		state = newClientVocabulary()
		join.clients[clientID] = state
	}
	return state
}

func (join *VocabularyJoin) addVocabulary(msg middleware.Message, clientID string, batchID uint64, records []inner.VocabularyItem) error {
	state := join.client(clientID)
	if state.totalKnown && batchID > state.totalBatches {
		return fmt.Errorf("Q3 batch_id %d exceeds total_batches %d", batchID, state.totalBatches)
	}
	if state.hasBatch(batchID) {
		return join.flushAndFinish(clientID, state)
	}

	log, err := join.outputStore.Log(clientID, nil)
	if err != nil {
		return err
	}
	if err := log.Append(kindQ3Input, batchID, []byte(msg.Body)); err != nil {
		return err
	}
	state.applyBatch(batchID, records)
	return join.finishInput(clientID, state, log)
}

func (join *VocabularyJoin) handleEndOfInput(msg middleware.Message, clientID string, totalBatches uint64) error {
	state := join.client(clientID)
	if err := state.validateTotal(totalBatches); err != nil {
		return err
	}
	if state.totalKnown {
		return join.flushAndFinish(clientID, state)
	}

	log, err := join.outputStore.Log(clientID, nil)
	if err != nil {
		return err
	}
	if err := log.Append(kindQ3Input, 0, []byte(msg.Body)); err != nil {
		return err
	}
	if err := state.setTotal(totalBatches); err != nil {
		return err
	}
	return join.finishInput(clientID, state, log)
}

func (join *VocabularyJoin) finishInput(clientID string, state *clientVocabulary, log *wal.Log) error {
	if err := join.flushAndFinish(clientID, state); err != nil {
		return err
	}
	if _, active := join.clients[clientID]; !active {
		return nil
	}
	return join.maybeSnapshot(clientID, state, log)
}

func (join *VocabularyJoin) flushAndFinish(clientID string, state *clientVocabulary) error {
	if err := join.flushPendingResults(clientID, state); err != nil {
		return err
	}
	return join.finishIfReady(clientID, state)
}

func (join *VocabularyJoin) flushPendingResults(clientID string, state *clientVocabulary) error {
	if len(state.pendingResults) == 0 {
		return nil
	}
	log, err := join.outputStore.Log(clientID, nil)
	if err != nil {
		return err
	}
	for len(state.pendingOrder) > 0 {
		batchID := state.pendingOrder[0]
		matches, pending := state.pendingResults[batchID]
		if !pending {
			return fmt.Errorf("Q3 pending order references batch_id %d without a result", batchID)
		}
		if err := join.publishResults(clientID, batchID, matches); err != nil {
			return err
		}
		if err := log.Append(kindQ3ResultConfirmed, batchID, nil); err != nil {
			return err
		}
		if err := state.confirmResult(batchID); err != nil {
			return err
		}
	}
	return nil
}

func (join *VocabularyJoin) finishIfReady(clientID string, state *clientVocabulary) error {
	if !state.complete() || len(state.pendingResults) != 0 {
		return nil
	}
	log, err := join.outputStore.Log(clientID, nil)
	if err != nil {
		return err
	}
	if err := join.publishEOF(clientID); err != nil {
		return err
	}
	if err := log.Append(kindQ3EOFConfirmed, state.totalBatches, nil); err != nil {
		return err
	}
	state.eofConfirmed = true
	slog.Info("Published Q3 EOF", "clientID", clientID, "batches", state.totalBatches, "distinctWords", len(state.words))
	return join.forgetLocked(clientID)
}

func (join *VocabularyJoin) forget(clientID string) error {
	join.mu.Lock()
	defer join.mu.Unlock()
	return join.forgetLocked(clientID)
}

func (join *VocabularyJoin) forgetLocked(clientID string) error {
	if err := join.tombstones.Add(clientID); err != nil {
		return fmt.Errorf("persisting Q3 tombstone of client %q: %w", clientID, err)
	}
	delete(join.clients, clientID)
	delete(join.inputsSinceSnapshot, clientID)
	if err := join.outputStore.Remove(clientID); err != nil {
		return fmt.Errorf("removing Q3 WAL of client %q: %w", clientID, err)
	}
	return nil
}

func (join *VocabularyJoin) recover() error {
	clientIDs, err := join.outputStore.Clients()
	if err != nil {
		return err
	}
	sort.Strings(clientIDs)
	for _, clientID := range clientIDs {
		if join.tombstones.Has(clientID) {
			if err := join.outputStore.Remove(clientID); err != nil {
				return fmt.Errorf("removing tombstoned Q3 client %q: %w", clientID, err)
			}
			slog.Info("Removed tombstoned Q3 client WAL", "clientID", clientID)
			continue
		}
		state := newClientVocabulary()
		join.clients[clientID] = state
		records := 0
		tailInputs := 0
		hasSnapshot := false
		_, err := join.outputStore.OpenLog(clientID, func(data []byte) error {
			restored, err := unmarshalClientVocabulary(data)
			if err != nil {
				return err
			}
			state = restored
			join.clients[clientID] = restored
			hasSnapshot = true
			return nil
		}, func(record wal.Record) error {
			records++
			if record.Kind == kindQ3Input {
				tailInputs++
			}
			if state.eofConfirmed {
				return fmt.Errorf("record %d appears after Q3 EOF_CONFIRMED", records)
			}
			if err := join.replayRecord(clientID, state, record); err != nil {
				return fmt.Errorf("record %d: %w", records, err)
			}
			return nil
		})
		if err != nil {
			delete(join.clients, clientID)
			return err
		}

		pending := len(state.pendingResults)
		if state.eofConfirmed {
			if err := join.forgetLocked(clientID); err != nil {
				return fmt.Errorf("finishing recovered Q3 client %q: %w", clientID, err)
			}
		} else if err := join.flushAndFinish(clientID, state); err != nil {
			return fmt.Errorf("recovering Q3 client %q: %w", clientID, err)
		}
		_, active := join.clients[clientID]
		if active {
			join.inputsSinceSnapshot[clientID] = tailInputs
		}
		slog.Info("Recovered Q3 client from WAL", "clientID", clientID, "snapshot", hasSnapshot, "records", records,
			"pendingResults", pending, "finished", !active)
	}
	return nil
}

func (join *VocabularyJoin) replayRecord(clientID string, state *clientVocabulary, record wal.Record) error {
	switch record.Kind {
	case kindQ3Input:
		vocabularyMsg, err := decodeVocabularyMessage(middleware.Message{Body: string(record.Body)})
		if err != nil {
			return fmt.Errorf("decoding Q3 input: %w", err)
		}
		if vocabularyMsg.ClientID != clientID {
			return fmt.Errorf("Q3 input belongs to client %q instead of %q", vocabularyMsg.ClientID, clientID)
		}
		switch vocabularyMsg.Type {
		case inner.MsgData:
			if record.N != vocabularyMsg.BatchID {
				return fmt.Errorf("Q3 input key %d does not match batch_id %d", record.N, vocabularyMsg.BatchID)
			}
			if state.hasBatch(vocabularyMsg.BatchID) {
				return fmt.Errorf("duplicated Q3 input batch_id %d", vocabularyMsg.BatchID)
			}
			if state.totalKnown && vocabularyMsg.BatchID > state.totalBatches {
				return fmt.Errorf("Q3 batch_id %d exceeds total_batches %d", vocabularyMsg.BatchID, state.totalBatches)
			}
			state.applyBatch(vocabularyMsg.BatchID, vocabularyMsg.Records)
		case inner.MsgEOF:
			if record.N != 0 {
				return fmt.Errorf("Q3 EOF input has non-zero key %d", record.N)
			}
			if state.totalKnown {
				return fmt.Errorf("duplicated Q3 EOF input")
			}
			if err := state.setTotal(*vocabularyMsg.TotalBatches); err != nil {
				return err
			}
		}
	case kindQ3ResultConfirmed:
		if len(record.Body) != 0 {
			return fmt.Errorf("Q3 RESULT_CONFIRMED contains a body")
		}
		return state.confirmResult(record.N)
	case kindQ3EOFConfirmed:
		if len(record.Body) != 0 {
			return fmt.Errorf("Q3 EOF_CONFIRMED contains a body")
		}
		if !state.complete() {
			return fmt.Errorf("Q3 EOF_CONFIRMED before all batches were received")
		}
		if len(state.pendingResults) != 0 {
			return fmt.Errorf("Q3 EOF_CONFIRMED with pending results")
		}
		if record.N != state.totalBatches {
			return fmt.Errorf("Q3 EOF_CONFIRMED total %d does not match %d", record.N, state.totalBatches)
		}
		state.eofConfirmed = true
	default:
		return fmt.Errorf("unknown Q3 WAL record kind %d", record.Kind)
	}
	return nil
}
