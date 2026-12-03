package main

import (
	"log/slog"
	"os"

	"trabajo-final-distribuidos/common/config"
	"trabajo-final-distribuidos/common/healthcheck"
	"trabajo-final-distribuidos/common/logger"
	"trabajo-final-distribuidos/q5avgpartial/q5avgpartial"
)

func loadConfig() (q5avgpartial.AvgPartialConfig, error) {
	momHost, err := config.RequiredString("MOM_HOST")
	if err != nil {
		return q5avgpartial.AvgPartialConfig{}, err
	}

	momPort, err := config.RequiredInt("MOM_PORT")
	if err != nil {
		return q5avgpartial.AvgPartialConfig{}, err
	}

	avgPartialID, err := config.RequiredInt("Q5_AVG_PARTIAL_ID")
	if err != nil {
		return q5avgpartial.AvgPartialConfig{}, err
	}

	avgPartialAmount, err := config.RequiredInt("Q5_AVG_PARTIAL_AMOUNT")
	if err != nil {
		return q5avgpartial.AvgPartialConfig{}, err
	}

	dataDir, err := config.RequiredString("DATA_DIR")
	if err != nil {
		return q5avgpartial.AvgPartialConfig{}, err
	}

	tombstoneTTL, err := config.RequiredDuration("TOMBSTONE_TTL")
	if err != nil {
		return q5avgpartial.AvgPartialConfig{}, err
	}

	snapshotInterval, err := config.RequiredInt("Q5_SNAPSHOT_INTERVAL")
	if err != nil {
		return q5avgpartial.AvgPartialConfig{}, err
	}

	prefetch, err := config.OptionalInt("Q5_AVG_PARTIAL_PREFETCH", 1)
	if err != nil {
		return q5avgpartial.AvgPartialConfig{}, err
	}

	return q5avgpartial.AvgPartialConfig{
		MOMHost:          momHost,
		MOMPort:          momPort,
		AvgPartialID:     avgPartialID,
		AvgPartialAmount: avgPartialAmount,
		DataDir:          dataDir,
		TombstoneTTL:     tombstoneTTL,
		Prefetch:         prefetch,
		SnapshotInterval: snapshotInterval,
	}, nil
}

func run() int {
	logger.Setup()

	workerConfig, err := loadConfig()
	if err != nil {
		slog.Error("While loading avg partial config", "err", err)
		return 1
	}

	healthSrv, err := healthcheck.StartFromEnv()
	if err != nil {
		slog.Error("While starting avg partial healthcheck server", "err", err)
		return 1
	}
	defer healthSrv.CloseAndLog()

	partial, err := q5avgpartial.NewAvgPartial(workerConfig, healthSrv.MarkError)
	if err != nil {
		slog.Error("While initializing avg partial", "err", err)
		return 1
	}

	if err := partial.Run(); err != nil {
		slog.Error("Avg partial stopped with error", "err", err)
		return 1
	}
	return 0
}

func main() {
	os.Exit(run())
}
