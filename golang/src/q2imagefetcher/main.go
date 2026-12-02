package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"strconv"
	"syscall"

	"trabajo-final-distribuidos/common/config"
	"trabajo-final-distribuidos/common/healthcheck"
	"trabajo-final-distribuidos/common/logger"
	"trabajo-final-distribuidos/common/result"
	"trabajo-final-distribuidos/q2imagefetcher/q2imagefetcher"
)

func loadConfig() (q2imagefetcher.FetcherConfig, error) {
	momHost, err := config.RequiredString("MOM_HOST")
	if err != nil {
		return q2imagefetcher.FetcherConfig{}, err
	}
	momPort, err := config.RequiredInt("MOM_PORT")
	if err != nil {
		return q2imagefetcher.FetcherConfig{}, err
	}
	if momPort < 1 || momPort > 65535 {
		return q2imagefetcher.FetcherConfig{}, fmt.Errorf("MOM_PORT must be between 1 and 65535: %d", momPort)
	}
	dataDir, err := config.RequiredString("DATA_DIR")
	if err != nil {
		return q2imagefetcher.FetcherConfig{}, err
	}
	chunkSize, err := config.OptionalInt("CHUNK_SIZE", result.DefaultQ2ChunkSize)
	if err != nil {
		return q2imagefetcher.FetcherConfig{}, err
	}
	maxPendingRequests, err := config.OptionalInt("Q2_MAX_PENDING_REQUESTS", 4)
	if err != nil {
		return q2imagefetcher.FetcherConfig{}, err
	}
	downloadWorkers, err := config.OptionalInt("Q2_DOWNLOAD_WORKERS", 1)
	if err != nil {
		return q2imagefetcher.FetcherConfig{}, err
	}
	fetcherID, err := config.OptionalInt("Q2_FETCHER_ID", 0)
	if err != nil {
		return q2imagefetcher.FetcherConfig{}, err
	}
	fetcherAmount, err := config.OptionalInt("Q2_FETCHER_AMOUNT", 1)
	if err != nil {
		return q2imagefetcher.FetcherConfig{}, err
	}
	tombstoneTTL, err := config.RequiredDuration("TOMBSTONE_TTL")
	if err != nil {
		return q2imagefetcher.FetcherConfig{}, err
	}
	enterpriseEnabled, err := strconv.ParseBool(config.OptionalString("WIKIMEDIA_ENTERPRISE_ENABLED", "false"))
	if err != nil {
		return q2imagefetcher.FetcherConfig{}, fmt.Errorf("invalid WIKIMEDIA_ENTERPRISE_ENABLED: %w", err)
	}
	enterpriseToken, err := loadEnterpriseToken(enterpriseEnabled)
	if err != nil {
		return q2imagefetcher.FetcherConfig{}, err
	}

	return q2imagefetcher.FetcherConfig{
		MOMHost:            momHost,
		MOMPort:            momPort,
		DataDir:            dataDir,
		ChunkSize:          chunkSize,
		MaxPendingRequests: maxPendingRequests,
		DownloadWorkers:    downloadWorkers,
		FetcherID:          fetcherID,
		FetcherAmount:      fetcherAmount,
		TombstoneTTL:       tombstoneTTL,
		EnterpriseEnabled:  enterpriseEnabled,
		EnterpriseToken:    enterpriseToken,
	}, nil
}

func loadEnterpriseToken(enabled bool) (string, error) {
	if !enabled {
		return "", nil
	}
	return config.RequiredString("WIKIMEDIA_ENTERPRISE_ACCESS_TOKEN")
}

func run() int {
	logger.Setup()
	workerConfig, err := loadConfig()
	if err != nil {
		slog.Error("While loading Image Fetcher config", "err", err)
		return 1
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()
	healthSrv, err := healthcheck.StartFromEnv()
	if err != nil {
		slog.Error("While starting Q2 image fetcher healthcheck server", "err", err)
		return 1
	}
	defer healthSrv.CloseAndLog()
	worker, err := q2imagefetcher.NewFetcher(workerConfig, healthSrv.MarkError)
	if err != nil {
		slog.Error("While initializing Image Fetcher", "err", err)
		return 1
	}
	if err := worker.Run(ctx); err != nil {
		if ctx.Err() != nil && errors.Is(err, context.Canceled) {
			slog.Info("Image Fetcher interrupted", "err", err)
			return 0
		}
		slog.Error("Image Fetcher stopped with error", "err", err)
		return 1
	}
	return 0
}

func main() {
	os.Exit(run())
}
