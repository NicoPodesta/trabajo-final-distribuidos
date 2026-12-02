package walstage

import (
	"fmt"
	"log/slog"

	"trabajo-final-distribuidos/common/middleware"
	"trabajo-final-distribuidos/common/wal"
)

type replayed[R any] struct {
	closed      *R
	emitted     bool
	records     int
	hasSnapshot bool
}

func (stage *Stage[U, R]) Recover() error {
	stage.mu.Lock()
	defer stage.mu.Unlock()

	clientIDs, err := stage.store.Clients()
	if err != nil {
		return err
	}
	for _, clientID := range clientIDs {
		if stage.tombstones.Has(clientID) {
			slog.Info("Removing WAL of a finished client", "stage", stage.name, "clientID", clientID)
			if err := stage.store.Remove(clientID); err != nil {
				return err
			}
			continue
		}
		result, err := stage.replay(clientID)
		if err != nil {
			return err
		}
		if err := stage.finishRecovery(clientID, result); err != nil {
			return err
		}
	}
	return nil
}

func (stage *Stage[U, R]) replay(clientID string) (replayed[R], error) {
	var result replayed[R]
	var loadSnapshot func([]byte) error
	if stage.handlers.Restore != nil {
		loadSnapshot = func(data []byte) error {
			result.hasSnapshot = true
			return stage.handlers.Restore(clientID, data)
		}
	}

	_, err := stage.store.OpenLog(clientID, loadSnapshot, func(record wal.Record) error {
		result.records++
		switch record.Kind {
		case kindInput:
			received, err := stage.handlers.Decode(middleware.Message{Body: string(record.Body)})
			if err != nil {
				return fmt.Errorf("decoding record %d: %w", result.records, err)
			}
			if closed, done := stage.handlers.Apply(received); done {
				result.closed = &closed
			}
		case kindEmitted:
			result.emitted = true
		default:
			return fmt.Errorf("unknown kind %d in record %d", record.Kind, result.records)
		}
		return nil
	})
	return result, err
}

func (stage *Stage[U, R]) finishRecovery(clientID string, result replayed[R]) error {
	slog.Info("Recovered from WAL", "stage", stage.name, "clientID", clientID,
		"snapshot", result.hasSnapshot, "records", result.records, "emitted", result.emitted)

	switch {
	case result.emitted:
		delete(stage.walRecords, clientID)
		if err := stage.tombstones.Add(clientID); err != nil {
			return err
		}
		return stage.store.Remove(clientID)
	case result.closed != nil:
		delete(stage.walRecords, clientID)
		return stage.emit(clientID, *result.closed)
	}
	stage.walRecords[clientID] = result.records
	return nil
}
