package q2imagefetcher

import (
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strings"

	"trabajo-final-distribuidos/common/middleware"
	"trabajo-final-distribuidos/common/resultpublisher"
)

const imageDownloadsQueueName = "image_downloads"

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
	settings := middleware.ConnSettings{Hostname: config.MOMHost, Port: config.MOMPort}
	queueName := imageDownloadsQueueName
	if config.FetcherAmount > 1 {
		queueName = fmt.Sprintf("%s_%d", imageDownloadsQueueName, config.FetcherID)
	}
	queue, err := middleware.CreateQueueWithPrefetchAndRetry(queueName, settings, config.MaxPendingRequests)
	if err != nil {
		return nil, err
	}
	return &Fetcher{
		id:                 config.FetcherID,
		queueName:          queueName,
		downloadsQueue:     queue,
		publisher:          resultpublisher.NewConfirmed(settings, middleware.DefaultConfirmTimeout),
		imagesDir:          imagesDir,
		chunkSize:          config.ChunkSize,
		maxPendingRequests: config.MaxPendingRequests,
		downloadWorkers:    config.DownloadWorkers,
		filterAmount:       config.FilterAmount,
	}, nil
}
