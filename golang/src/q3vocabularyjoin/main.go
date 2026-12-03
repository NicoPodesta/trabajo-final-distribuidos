package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"trabajo-final-distribuidos/common/config"
	"trabajo-final-distribuidos/common/healthcheck"
	"trabajo-final-distribuidos/common/logger"
	"trabajo-final-distribuidos/q3vocabularyjoin/q3vocabularyjoin"
)

func loadConfig() (q3vocabularyjoin.VocabularyJoinConfig, error) {
	momHost, err := config.RequiredString("MOM_HOST")
	if err != nil {
		return q3vocabularyjoin.VocabularyJoinConfig{}, err
	}
	momPort, err := config.RequiredInt("MOM_PORT")
	if err != nil {
		return q3vocabularyjoin.VocabularyJoinConfig{}, err
	}
	if momPort < 1 || momPort > 65535 {
		return q3vocabularyjoin.VocabularyJoinConfig{}, fmt.Errorf("MOM_PORT must be between 1 and 65535: %d", momPort)
	}
	dataDir, err := config.RequiredString("DATA_DIR")
	if err != nil {
		return q3vocabularyjoin.VocabularyJoinConfig{}, err
	}
	tombstoneTTL, err := config.RequiredDuration("TOMBSTONE_TTL")
	if err != nil {
		return q3vocabularyjoin.VocabularyJoinConfig{}, err
	}
	joinID, err := config.OptionalInt("Q3_JOIN_ID", 0)
	if err != nil {
		return q3vocabularyjoin.VocabularyJoinConfig{}, err
	}
	if joinID < 0 {
		return q3vocabularyjoin.VocabularyJoinConfig{}, fmt.Errorf("Q3_JOIN_ID must not be negative")
	}
	prefetch, err := config.OptionalInt("Q3_JOIN_PREFETCH", 1)
	if err != nil {
		return q3vocabularyjoin.VocabularyJoinConfig{}, err
	}
	snapshotInterval, err := config.RequiredInt("Q3_SNAPSHOT_INTERVAL")
	if err != nil {
		return q3vocabularyjoin.VocabularyJoinConfig{}, err
	}
	return q3vocabularyjoin.VocabularyJoinConfig{
		MOMHost:          momHost,
		MOMPort:          momPort,
		DataDir:          dataDir,
		TombstoneTTL:     tombstoneTTL,
		JoinID:           joinID,
		Prefetch:         prefetch,
		SnapshotInterval: snapshotInterval,
	}, nil
}

func run() int {
	logger.Setup()
	workerConfig, err := loadConfig()
	if err != nil {
		slog.Error("While loading Q3 vocabulary join config", "err", err)
		return 1
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()
	healthSrv, err := healthcheck.StartFromEnv()
	if err != nil {
		slog.Error("While starting Q3 vocabulary join healthcheck server", "err", err)
		return 1
	}
	defer healthSrv.CloseAndLog()
	worker, err := q3vocabularyjoin.NewVocabularyJoin(workerConfig, healthSrv.MarkError)
	if err != nil {
		slog.Error("While initializing Q3 vocabulary join", "err", err)
		return 1
	}
	if err := worker.Run(ctx); err != nil {
		if ctx.Err() != nil && errors.Is(err, context.Canceled) {
			slog.Info("Q3 vocabulary join interrupted", "err", err)
			return 0
		}
		slog.Error("Q3 vocabulary join stopped with error", "err", err)
		return 1
	}
	return 0
}

func main() {
	os.Exit(run())
}
