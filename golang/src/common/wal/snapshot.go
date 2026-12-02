package wal

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

const (
	snapshotPrefix = "snapshot."
	logGenPrefix   = "log."
)

func logNameForGen(gen uint64) string {
	if gen == 0 {
		return logFileName
	}
	return fmt.Sprintf("%s%d", logGenPrefix, gen)
}

func snapshotNameForGen(gen uint64) string {
	return fmt.Sprintf("%s%d", snapshotPrefix, gen)
}

func parseGenFile(name, prefix string) (uint64, bool) {
	if !strings.HasPrefix(name, prefix) || strings.HasSuffix(name, ".tmp") {
		return 0, false
	}
	gen, err := strconv.ParseUint(strings.TrimPrefix(name, prefix), 10, 64)
	if err != nil || gen == 0 {
		return 0, false
	}
	return gen, true
}

func resolveGeneration(dir string) (uint64, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return 0, fmt.Errorf("reading WAL directory %q: %w", dir, err)
	}

	var highest uint64
	for _, entry := range entries {
		name := entry.Name()
		if strings.HasSuffix(name, ".tmp") {
			if err := os.Remove(filepath.Join(dir, name)); err != nil && !errors.Is(err, os.ErrNotExist) {
				return 0, fmt.Errorf("removing temporary file %q: %w", name, err)
			}
			continue
		}
		if gen, ok := parseGenFile(name, snapshotPrefix); ok && gen > highest {
			highest = gen
		}
	}
	return highest, nil
}

func cleanupOldGenerations(dir string, keepGen uint64) error {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return fmt.Errorf("listing WAL directory %q for cleanup: %w", dir, err)
	}

	keepLog := logNameForGen(keepGen)
	keepSnap := ""
	if keepGen > 0 {
		keepSnap = snapshotNameForGen(keepGen)
	}

	removed := false
	for _, entry := range entries {
		name := entry.Name()
		if name == keepLog || name == keepSnap {
			continue
		}
		if name == logFileName || strings.HasPrefix(name, logGenPrefix) || strings.HasPrefix(name, snapshotPrefix) {
			if err := os.Remove(filepath.Join(dir, name)); err != nil && !errors.Is(err, os.ErrNotExist) {
				return fmt.Errorf("removing old WAL file %q: %w", name, err)
			}
			removed = true
		}
	}
	if removed {
		return syncDir(dir)
	}
	return nil
}

func writeFileAtomicSync(path string, data []byte) error {
	file, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	n, writeErr := file.Write(data)
	if writeErr == nil && n != len(data) {
		writeErr = fmt.Errorf("short write: %d of %d bytes", n, len(data))
	}
	if writeErr != nil {
		return errors.Join(writeErr, file.Close())
	}
	if err := file.Sync(); err != nil {
		return errors.Join(err, file.Close())
	}
	return file.Close()
}

func (log *Log) SaveSnapshot(snapshot []byte) error {
	log.mu.Lock()
	defer log.mu.Unlock()

	if log.closed {
		return ErrClosed
	}
	if log.broken != nil {
		return log.broken
	}
	if log.dir == "" {
		return errors.New("wal: save snapshot requires a store-managed log")
	}

	nextGen := log.gen + 1
	snapTmpPath := filepath.Join(log.dir, snapshotNameForGen(nextGen)+".tmp")
	snapPath := filepath.Join(log.dir, snapshotNameForGen(nextGen))
	nextLogPath := filepath.Join(log.dir, logNameForGen(nextGen))

	if err := writeFileAtomicSync(snapTmpPath, snapshot); err != nil {
		_ = os.Remove(snapTmpPath)
		return fmt.Errorf("writing snapshot of client %q: %w", log.clientID, err)
	}

	nextFile, err := os.OpenFile(nextLogPath, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0o644)
	if err != nil {
		_ = os.Remove(snapTmpPath)
		return fmt.Errorf("creating rotated WAL of client %q: %w", log.clientID, err)
	}
	if err := errors.Join(nextFile.Sync(), syncDir(log.dir)); err != nil {
		_ = nextFile.Close()
		_ = os.Remove(nextLogPath)
		_ = os.Remove(snapTmpPath)
		return fmt.Errorf("syncing rotated WAL of client %q: %w", log.clientID, err)
	}

	if err := os.Rename(snapTmpPath, snapPath); err != nil {
		_ = nextFile.Close()
		_ = os.Remove(nextLogPath)
		_ = os.Remove(snapTmpPath)
		return fmt.Errorf("committing snapshot of client %q: %w", log.clientID, err)
	}
	if err := syncDir(log.dir); err != nil {
		_ = nextFile.Close()
		log.broken = fmt.Errorf("syncing snapshot directory of client %q: %w", log.clientID, err)
		return log.broken
	}

	oldFile := log.file
	log.file = nextFile
	log.gen = nextGen
	log.offset = 0

	closeErr := oldFile.Close()
	cleanupErr := cleanupOldGenerations(log.dir, nextGen)
	return errors.Join(closeErr, cleanupErr)
}
