package gateway

import (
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
)

type openSessions struct {
	mu   sync.Mutex
	path string
	log  *wal.Log
	open map[string]struct{}
}

func openSessionsFile(path string) (*openSessions, error) {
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
	return sessions, nil
}

func (sessions *openSessions) opened(clientID string) error {
	sessions.mu.Lock()
	defer sessions.mu.Unlock()
	if err := sessions.log.Append(kindSessionOpened, 0, []byte(clientID)); err != nil {
		return err
	}
	sessions.open[clientID] = struct{}{}
	return nil
}

func (sessions *openSessions) closed(clientID string) error {
	sessions.mu.Lock()
	defer sessions.mu.Unlock()
	if err := sessions.log.Append(kindSessionClosed, 0, []byte(clientID)); err != nil {
		return err
	}
	delete(sessions.open, clientID)
	return nil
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
	if len(pending) == 0 {
		return 0, nil
	}
	return len(pending), sessions.reset()
}

func (sessions *openSessions) reset() error {
	if err := sessions.log.Close(); err != nil {
		return err
	}
	if err := os.Remove(sessions.path); err != nil {
		return fmt.Errorf("removing %q: %w", sessions.path, err)
	}
	if err := wal.SyncDir(filepath.Dir(sessions.path)); err != nil {
		return fmt.Errorf("syncing directory of %q: %w", sessions.path, err)
	}
	log, err := wal.OpenFile(sessions.path, nil)
	if err != nil {
		return err
	}
	sessions.log = log
	sessions.open = make(map[string]struct{})
	return nil
}

func (sessions *openSessions) close() error {
	sessions.mu.Lock()
	defer sessions.mu.Unlock()
	return sessions.log.Close()
}
