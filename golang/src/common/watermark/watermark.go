package watermark

import "sort"

type State struct {
	Next  uint64   `json:"next"`
	Ahead []uint64 `json:"ahead,omitempty"`
}

type Watermark struct {
	next  uint64
	ahead map[uint64]struct{}
}

func New() *Watermark {
	return &Watermark{ahead: make(map[uint64]struct{})}
}

func FromState(state State) *Watermark {
	ahead := make(map[uint64]struct{}, len(state.Ahead))
	for _, index := range state.Ahead {
		if index > state.Next {
			ahead[index] = struct{}{}
		}
	}
	return &Watermark{next: state.Next, ahead: ahead}
}

func (watermark *Watermark) Snapshot() State {
	var ahead []uint64
	if len(watermark.ahead) > 0 {
		ahead = make([]uint64, 0, len(watermark.ahead))
		for index := range watermark.ahead {
			ahead = append(ahead, index)
		}
		sort.Slice(ahead, func(i, j int) bool { return ahead[i] < ahead[j] })
	}
	return State{Next: watermark.next, Ahead: ahead}
}

func (watermark *Watermark) Seen(index uint64) bool {
	if index < watermark.next {
		return true
	}
	_, seen := watermark.ahead[index]
	return seen
}

func (watermark *Watermark) Add(index uint64) bool {
	if watermark.Seen(index) {
		return false
	}
	if index > watermark.next {
		watermark.ahead[index] = struct{}{}
		return true
	}

	watermark.next++
	for {
		if _, seen := watermark.ahead[watermark.next]; !seen {
			return true
		}
		delete(watermark.ahead, watermark.next)
		watermark.next++
	}
}

func (watermark *Watermark) Contiguous() uint64 {
	return watermark.next
}
