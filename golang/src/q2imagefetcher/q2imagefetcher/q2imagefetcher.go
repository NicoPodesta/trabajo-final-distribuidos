package q2imagefetcher

import (
	"errors"
	"fmt"
	"log/slog"
	"math"
	"os"
	"path/filepath"
	"strings"
	"sync"

	"trabajo-final-distribuidos/common/middleware"
	"trabajo-final-distribuidos/common/resultpublisher"
	"trabajo-final-distribuidos/common/wal"
)

const (
	imageDownloadsQueueName      = "image_downloads"
	kindQ2OutputConfirmed   byte = 1
)

type FetcherConfig struct {
	MOMHost            string
	MOMPort            int
	DataDir            string
	ChunkSize          int
	MaxPendingRequests int
	DownloadWorkers    int
	FilterAmount       int
	FetcherID          int
	FetcherAmount      int
}

type Fetcher struct {
	id                 int
	queueName          string
	downloadsQueue     middleware.Middleware
	publisher          imagePublisher
	imagesDir          string
	outputStore        *wal.Store
	confirmedMu        sync.RWMutex
	confirmedOutputs   map[requestKey]struct{}
	chunkSize          int
	maxPendingRequests int
	downloadWorkers    int
	filterAmount       int
}

type imagePublisher interface {
	Publish(clientID string, msg middleware.Message) error
	Close() error
}

func NewFetcher(config FetcherConfig) (*Fetcher, error) {
	if config.FetcherAmount < 1 || config.FetcherID < 0 || config.FetcherID >= config.FetcherAmount {
		return nil, fmt.Errorf("invalid Q2 fetcher identity or amount")
	}
	if config.FilterAmount < 1 {
		return nil, fmt.Errorf("Q2_FILTER_AMOUNT must be positive")
	}
	if config.ChunkSize <= 0 || uint64(config.ChunkSize) > math.MaxUint32 {
		return nil, fmt.Errorf("CHUNK_SIZE must be positive and fit in uint32")
	}
	if config.MaxPendingRequests < 2 || config.MaxPendingRequests > math.MaxUint16 {
		return nil, fmt.Errorf("Q2_MAX_PENDING_REQUESTS must be between 2 and 65535")
	}
	if config.DownloadWorkers < 1 || config.DownloadWorkers > config.MaxPendingRequests {
		return nil, fmt.Errorf("Q2_DOWNLOAD_WORKERS must be between 1 and Q2_MAX_PENDING_REQUESTS")
	}
	if strings.TrimSpace(config.DataDir) == "" {
		return nil, fmt.Errorf("DATA_DIR must not be empty")
	}
	imagesDir := filepath.Join(config.DataDir, "images")
	if err := os.MkdirAll(imagesDir, 0o755); err != nil {
		return nil, fmt.Errorf("creating Q2 image cache %q: %w", imagesDir, err)
	}
	if err := syncImageDirectory(config.DataDir); err != nil {
		return nil, fmt.Errorf("syncing Q2 data directory %q: %w", config.DataDir, err)
	}
	outputStore, confirmedOutputs, err := openConfirmedOutputs(filepath.Join(config.DataDir, "wal"))
	if err != nil {
		return nil, err
	}
	if err := syncImageDirectory(config.DataDir); err != nil {
		_ = outputStore.Close()
		return nil, fmt.Errorf("syncing Q2 data directory %q: %w", config.DataDir, err)
	}
	for key := range confirmedOutputs {
		completePath, partialPath := imageCachePaths(imagesDir, key.clientID, key.requestID)
		if err := errors.Join(removeImageFile(completePath), removeImageFile(partialPath)); err != nil {
			slog.Warn("Failed to remove recovered Q2 image cache", "clientID", key.clientID,
				"imageID", key.requestID, "err", err)
		}
	}
	settings := middleware.ConnSettings{Hostname: config.MOMHost, Port: config.MOMPort}
	queueName := imageDownloadsQueueName
	if config.FetcherAmount > 1 {
		queueName = fmt.Sprintf("%s_%d", imageDownloadsQueueName, config.FetcherID)
	}
	queue, err := middleware.CreateQueueWithPrefetchAndRetry(queueName, settings, config.MaxPendingRequests)
	if err != nil {
		_ = outputStore.Close()
		return nil, err
	}
	return &Fetcher{
		id:                 config.FetcherID,
		queueName:          queueName,
		downloadsQueue:     queue,
		publisher:          resultpublisher.NewConfirmed(settings, middleware.DefaultConfirmTimeout),
		imagesDir:          imagesDir,
		outputStore:        outputStore,
		confirmedOutputs:   confirmedOutputs,
		chunkSize:          config.ChunkSize,
		maxPendingRequests: config.MaxPendingRequests,
		downloadWorkers:    config.DownloadWorkers,
		filterAmount:       config.FilterAmount,
	}, nil
}

func openConfirmedOutputs(dir string) (*wal.Store, map[requestKey]struct{}, error) {
	store, err := wal.Open(dir)
	if err != nil {
		return nil, nil, err
	}
	confirmed := make(map[requestKey]struct{})
	clientIDs, err := store.Clients()
	if err != nil {
		_ = store.Close()
		return nil, nil, err
	}
	for _, clientID := range clientIDs {
		_, err := store.Log(clientID, func(record wal.Record) error {
			if record.Kind != kindQ2OutputConfirmed || record.N != 0 || strings.TrimSpace(string(record.Body)) == "" {
				return fmt.Errorf("invalid Q2 confirmed output record")
			}
			confirmed[requestKey{clientID: clientID, requestID: string(record.Body)}] = struct{}{}
			return nil
		})
		if err != nil {
			_ = store.Close()
			return nil, nil, err
		}
	}
	if len(confirmed) > 0 {
		slog.Info("Recovered Q2 confirmed outputs from WAL", "outputs", len(confirmed))
	}
	return store, confirmed, nil
}

func (f *Fetcher) outputConfirmed(key requestKey) bool {
	f.confirmedMu.RLock()
	defer f.confirmedMu.RUnlock()
	_, confirmed := f.confirmedOutputs[key]
	return confirmed
}

func (f *Fetcher) confirmOutput(key requestKey) error {
	f.confirmedMu.Lock()
	defer f.confirmedMu.Unlock()
	if _, confirmed := f.confirmedOutputs[key]; confirmed {
		return nil
	}
	log, err := f.outputStore.Log(key.clientID, nil)
	if err != nil {
		return err
	}
	if err := log.Append(kindQ2OutputConfirmed, 0, []byte(key.requestID)); err != nil {
		return err
	}
	f.confirmedOutputs[key] = struct{}{}
	return nil
}
