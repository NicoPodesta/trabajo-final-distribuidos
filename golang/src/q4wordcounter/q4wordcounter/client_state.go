package q4wordcounter

import (
	"encoding/json"
	"fmt"

	"trabajo-final-distribuidos/common/messageprotocol/inner"
	"trabajo-final-distribuidos/common/watermark"
)

type clientState struct {
	counts map[string]uint32
	seen   *watermark.Watermark
	total  *uint64
}

func newClientState() *clientState {
	return &clientState{counts: make(map[string]uint32), seen: watermark.New()}
}

func (state *clientState) hasBatch(index uint64) bool {
	return state.seen.Seen(index)
}

func (state *clientState) hasTotal() bool {
	return state.total != nil
}

func (state *clientState) addBatch(index uint64, records []inner.WordCountItem) bool {
	if !state.seen.Add(index) {
		return false
	}
	for _, record := range records {
		state.counts[record.Word] += record.Count
	}
	return true
}

func (state *clientState) setTotal(total uint64) {
	state.total = &total
}

func (state *clientState) complete() bool {
	return state.hasTotal() && state.seen.Contiguous() >= *state.total
}

type savedState struct {
	Counts map[string]uint32 `json:"counts"`
	Seen   watermark.State   `json:"seen"`
	Total  *uint64           `json:"total,omitempty"`
}

func (state *clientState) marshal() ([]byte, error) {
	return json.Marshal(savedState{Counts: state.counts, Seen: state.seen.Snapshot(), Total: state.total})
}

func unmarshalClientState(data []byte) (*clientState, error) {
	var saved savedState
	if err := json.Unmarshal(data, &saved); err != nil {
		return nil, fmt.Errorf("decoding client state: %w", err)
	}
	if saved.Counts == nil {
		saved.Counts = make(map[string]uint32)
	}
	return &clientState{counts: saved.Counts, seen: watermark.FromState(saved.Seen), total: saved.Total}, nil
}
