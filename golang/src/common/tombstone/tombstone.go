package tombstone

import (
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"sync"
	"time"

	"trabajo-final-distribuidos/common/wal"
)

const kindClient byte = 1

type Set struct {
	mu      sync.Mutex
	path    string
	ttl     time.Duration
	log     *wal.Log
	clients map[string]time.Time
}

func Open(path string, ttl time.Duration) (*Set, error) {
	if ttl <= 0 {
		return nil, fmt.Errorf("tombstone ttl must be positive")
	}
	tmpPath := path + ".tmp"
	if err := os.Remove(tmpPath); err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, fmt.Errorf("removing %q: %w", tmpPath, err)
	}

	clients := make(map[string]time.Time)
	var records int
	log, err := wal.OpenFile(path, func(record wal.Record) error {
		if record.Kind != kindClient {
			return fmt.Errorf("unknown kind %d in tombstone record %d", record.Kind, records+1)
		}
		records++
		clients[string(record.Body)] = time.Unix(int64(record.N), 0)
		return nil
	})
	if err != nil {
		return nil, err
	}

	set := &Set{path: path, ttl: ttl, log: log, clients: clients}
	expired := set.dropExpired(time.Now())
	if expired > 0 || records > len(clients) {
		if err := set.compact(); err != nil {
			_ = log.Close()
			return nil, err
		}
		slog.Info("Compacted tombstones", "path", path, "records", records, "kept", len(set.clients), "expired", expired)
	}
	return set, nil
}

func (set *Set) dropExpired(now time.Time) int {
	var expired int
	for clientID, at := range set.clients {
		if now.Sub(at) > set.ttl {
			delete(set.clients, clientID)
			expired++
		}
	}
	return expired
}

func (set *Set) compact() error {
	path, tmpPath := set.path, set.path+".tmp"
	tmp, err := wal.OpenFile(tmpPath, nil)
	if err != nil {
		return err
	}
	for clientID, at := range set.clients {
		if err := tmp.Append(kindClient, uint64(at.Unix()), []byte(clientID)); err != nil {
			_ = tmp.Close()
			return err
		}
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpPath, path); err != nil {
		return fmt.Errorf("replacing %q: %w", path, err)
	}
	if err := wal.SyncDir(filepath.Dir(path)); err != nil {
		return fmt.Errorf("syncing directory of %q: %w", path, err)
	}

	old := set.log
	reopened, err := wal.OpenFile(path, nil)
	if err != nil {
		return err
	}
	set.log = reopened
	return old.Close()
}

func (set *Set) Has(clientID string) bool {
	set.mu.Lock()
	defer set.mu.Unlock()
	return set.fresh(clientID, time.Now())
}

func (set *Set) fresh(clientID string, now time.Time) bool {
	at, ok := set.clients[clientID]
	return ok && now.Sub(at) <= set.ttl
}

func (set *Set) Add(clientID string) error {
	set.mu.Lock()
	defer set.mu.Unlock()

	now := time.Now()
	if set.fresh(clientID, now) {
		return nil
	}
	if err := set.log.Append(kindClient, uint64(now.Unix()), []byte(clientID)); err != nil {
		return err
	}
	set.clients[clientID] = now

	expired := set.dropExpired(now)
	if expired == 0 {
		return nil
	}
	if err := set.compact(); err != nil {
		return err
	}
	slog.Info("Compacted tombstones", "path", set.path, "kept", len(set.clients), "expired", expired)
	return nil
}

func (set *Set) Close() error {
	return set.log.Close()
}
