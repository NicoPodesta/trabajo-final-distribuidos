package main

import (
	"log/slog"
	"os"

	"trabajo-final-distribuidos/common/config"
	"trabajo-final-distribuidos/common/healthcheck"
	"trabajo-final-distribuidos/common/logger"
	"trabajo-final-distribuidos/q5filter/q5filter"
)

func loadConfig() (q5filter.FilterConfig, error) {
	momHost, err := config.RequiredString("MOM_HOST")
	if err != nil {
		return q5filter.FilterConfig{}, err
	}

	momPort, err := config.RequiredInt("MOM_PORT")
	if err != nil {
		return q5filter.FilterConfig{}, err
	}

	filterID, err := config.RequiredInt("Q5_FILTER_ID")
	if err != nil {
		return q5filter.FilterConfig{}, err
	}

	dataDir, err := config.RequiredString("DATA_DIR")
	if err != nil {
		return q5filter.FilterConfig{}, err
	}

	tombstoneTTL, err := config.RequiredDuration("TOMBSTONE_TTL")
	if err != nil {
		return q5filter.FilterConfig{}, err
	}

	prefetch, err := config.OptionalInt("Q5_FILTER_PREFETCH", 1)
	if err != nil {
		return q5filter.FilterConfig{}, err
	}

	return q5filter.FilterConfig{
		MOMHost:      momHost,
		MOMPort:      momPort,
		FilterID:     filterID,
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
		slog.Error("While starting filter healthcheck server", "err", err)
		return 1
	}
	defer healthSrv.CloseAndLog()

	worker, err := q5filter.NewFilter(workerConfig, healthSrv.MarkError)
	if err != nil {
		slog.Error("While initializing filter", "err", err)
		return 1
	}

	if err := worker.Run(); err != nil {
		slog.Error("Filter stopped with error", "err", err)
		return 1
	}
	return 0
}

func main() {
	os.Exit(run())
}
