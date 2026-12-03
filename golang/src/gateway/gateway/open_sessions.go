package gateway

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"sync"

	"trabajo-final-distribuidos/common/wal"
)

const (
	kindSessionOpened byte = 1
	kindSessionClosed byte = 2

	compactMinRecords = 100
)

type openSessions struct {
	mu      sync.Mutex
	path    string
	log     *wal.Log
	open    map[string]struct{}
	records int
}

func openSessionsFile(path string) (*openSessions, error) {
	if err := os.Remove(path + ".tmp"); err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, fmt.Errorf("removing %q: %w", path+".tmp", err)
	}
	sessions := &openSessions{path: path, open: make(map[string]struct{})}
	var records int
	log, err := wal.OpenFile(path, func(record wal.Record) error {
		records++
		switch record.Kind {
		case kindSessionOpened:
			sessions.open[string(record.Body)] = struct{}{}
		case kindSessionClosed:
			delete(sessions.open, string(record.Body))
		default:
			return fmt.Errorf("unknown kind %d in record %d", record.Kind, records)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	sessions.log = log
	sessions.records = records
	return sessions, nil
}

func (sessions *openSessions) opened(clientID string) error {
	sessions.mu.Lock()
	defer sessions.mu.Unlock()
	if err := sessions.log.Append(kindSessionOpened, 0, []byte(clientID)); err != nil {
		return err
	}
	sessions.open[clientID] = struct{}{}
	sessions.records++
	return nil
}

func (sessions *openSessions) closed(clientID string) error {
	sessions.mu.Lock()
	defer sessions.mu.Unlock()
	if err := sessions.log.Append(kindSessionClosed, 0, []byte(clientID)); err != nil {
		return err
	}
	delete(sessions.open, clientID)
	sessions.records++

	if sessions.records < 2*len(sessions.open)+compactMinRecords {
		return nil
	}
	return sessions.compact()
}

func (sessions *openSessions) abandonAll(abort func(clientID string) error) (int, error) {
	sessions.mu.Lock()
	defer sessions.mu.Unlock()

	pending := make([]string, 0, len(sessions.open))
	for clientID := range sessions.open {
		pending = append(pending, clientID)
	}
	sort.Strings(pending)
	for _, clientID := range pending {
		if err := abort(clientID); err != nil {
			return 0, err
		}
	}
	if sessions.records == 0 {
		return 0, nil
	}
	sessions.open = make(map[string]struct{})
	return len(pending), sessions.compact()
}

func (sessions *openSessions) compact() error {
	tmpPath := sessions.path + ".tmp"
	tmp, err := wal.OpenFile(tmpPath, nil)
	if err != nil {
		return err
	}
	for clientID := range sessions.open {
		if err := tmp.Append(kindSessionOpened, 0, []byte(clientID)); err != nil {
			_ = tmp.Close()
			return err
		}
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpPath, sessions.path); err != nil {
		return fmt.Errorf("replacing %q: %w", sessions.path, err)
	}
	if err := wal.SyncDir(filepath.Dir(sessions.path)); err != nil {
		return fmt.Errorf("syncing directory of %q: %w", sessions.path, err)
	}

	old := sessions.log
	reopened, err := wal.OpenFile(sessions.path, nil)
	if err != nil {
		return err
	}
	sessions.log = reopened
	sessions.records = len(sessions.open)
	return old.Close()
}

func (sessions *openSessions) close() error {
	sessions.mu.Lock()
	defer sessions.mu.Unlock()
	return sessions.log.Close()
}
