package main

import (
	"log/slog"
	"os"

	"trabajo-final-distribuidos/common/config"
	"trabajo-final-distribuidos/common/healthcheck"
	"trabajo-final-distribuidos/common/logger"
	"trabajo-final-distribuidos/q1filter/q1filter"
)

func loadConfig() (q1filter.FilterConfig, error) {
	momHost, err := config.RequiredString("MOM_HOST")
	if err != nil {
		return q1filter.FilterConfig{}, err
	}

	momPort, err := config.RequiredInt("MOM_PORT")
	if err != nil {
		return q1filter.FilterConfig{}, err
	}

	filterID, err := config.OptionalInt("Q1_FILTER_ID", 0)
	if err != nil {
		return q1filter.FilterConfig{}, err
	}
	filterAmount, err := config.OptionalInt("Q1_FILTER_AMOUNT", 1)
	if err != nil {
		return q1filter.FilterConfig{}, err
	}
	dataDir, err := config.RequiredString("DATA_DIR")
	if err != nil {
		return q1filter.FilterConfig{}, err
	}
	tombstoneTTL, err := config.RequiredDuration("TOMBSTONE_TTL")
	if err != nil {
		return q1filter.FilterConfig{}, err
	}
	prefetch, err := config.OptionalInt("Q1_PREFETCH", 1)
	if err != nil {
		return q1filter.FilterConfig{}, err
	}

	return q1filter.FilterConfig{
		MOMHost:      momHost,
		MOMPort:      momPort,
		FilterID:     filterID,
		FilterAmount: filterAmount,
		DataDir:      dataDir,
		TombstoneTTL: tombstoneTTL,
		Prefetch:     prefetch,
	}, nil
}

func run() int {
	logger.Setup()
	workerConfig, err := loadConfig()
	if err != nil {
		slog.Error("While loading config", "err", err)
		return 1
	}

	healthSrv, err := healthcheck.StartFromEnv()
	if err != nil {
		slog.Error("While starting Q1 filter healthcheck server", "err", err)
		return 1
	}
	defer healthSrv.CloseAndLog()

	server, err := q1filter.NewFilter(workerConfig, healthSrv.MarkError)
	if err != nil {
		slog.Error("While initializing Q1 filter", "err", err)
		return 1
	}

	if err := server.Run(); err != nil {
		slog.Error("Q1 filter stopped with error", "err", err)
		return 1
	}
	return 0
}

func main() {
	os.Exit(run())
}
