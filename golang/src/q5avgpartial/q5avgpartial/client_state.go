package q5avgpartial

import (
	"encoding/json"
	"fmt"

	"trabajo-final-distribuidos/common/batchshard"
	"trabajo-final-distribuidos/common/watermark"
)

type totals struct {
	sum   uint64
	count uint64
}

func (clientTotals *totals) add(wordCounts []uint32) {
	for _, wordCount := range wordCounts {
		clientTotals.sum += uint64(wordCount)
		clientTotals.count++
	}
}

type clientState struct {
	totals totals
	seen   *watermark.Watermark
	total  *uint64
}

func newClientState() *clientState {
	return &clientState{seen: watermark.New()}
}

func (state *clientState) hasBatch(index uint64) bool {
	return state.seen.Seen(index)
}

func (state *clientState) hasTotal() bool {
	return state.total != nil
}

func (state *clientState) addBatch(index uint64, wordCounts []uint32) bool {
	if !state.seen.Add(index) {
		return false
	}
	state.totals.add(wordCounts)
	return true
}

func (state *clientState) setTotal(total uint64) {
	state.total = &total
}

func (state *clientState) complete(sequence batchshard.Sequence) bool {
	return state.hasTotal() && state.seen.Contiguous() >= sequence.Count(*state.total)
}

type savedState struct {
	Sum   uint64          `json:"sum"`
	Count uint64          `json:"count"`
	Seen  watermark.State `json:"seen"`
	Total *uint64         `json:"total,omitempty"`
}

func (state *clientState) marshal() ([]byte, error) {
	return json.Marshal(savedState{Sum: state.totals.sum, Count: state.totals.count, Seen: state.seen.Snapshot(), Total: state.total})
}

func unmarshalClientState(data []byte) (*clientState, error) {
	var saved savedState
	if err := json.Unmarshal(data, &saved); err != nil {
		return nil, fmt.Errorf("decoding client state: %w", err)
	}
	return &clientState{totals: totals{sum: saved.Sum, count: saved.Count}, seen: watermark.FromState(saved.Seen), total: saved.Total}, nil
}
