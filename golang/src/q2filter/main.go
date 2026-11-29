package main

import (
	"fmt"
	"log/slog"
	"os"

	"trabajo-final-distribuidos/common/config"
	"trabajo-final-distribuidos/common/healthcheck"
	"trabajo-final-distribuidos/common/logger"
	"trabajo-final-distribuidos/q2filter/q2filter"
)

func loadConfig() (q2filter.FilterConfig, error) {
	momHost, err := config.RequiredString("MOM_HOST")
	if err != nil {
		return q2filter.FilterConfig{}, err
	}

	momPort, err := config.RequiredInt("MOM_PORT")
	if err != nil {
		return q2filter.FilterConfig{}, err
	}
	if momPort < 1 || momPort > 65535 {
		return q2filter.FilterConfig{}, fmt.Errorf("MOM_PORT must be between 1 and 65535: %d", momPort)
	}

	filterID, err := config.OptionalInt("Q2_FILTER_ID", 0)
	if err != nil {
		return q2filter.FilterConfig{}, err
	}
	prefetch, err := config.OptionalInt("Q2_PREFETCH", 1)
	if err != nil {
		return q2filter.FilterConfig{}, err
	}
	fetcherAmount, err := config.OptionalInt("Q2_FETCHER_AMOUNT", 1)
	if err != nil {
		return q2filter.FilterConfig{}, err
	}
	dataDir, err := config.RequiredString("DATA_DIR")
	if err != nil {
		return q2filter.FilterConfig{}, err
	}
	tombstoneTTL, err := config.RequiredDuration("TOMBSTONE_TTL")
	if err != nil {
		return q2filter.FilterConfig{}, err
	}
	return q2filter.FilterConfig{
		MOMHost: momHost, MOMPort: momPort,
		FilterID: filterID, Prefetch: prefetch,
		FetcherAmount: fetcherAmount, DataDir: dataDir,
		TombstoneTTL: tombstoneTTL,
	}, nil
}

func run() int {
	logger.Setup()
	workerConfig, err := loadConfig()
	if err != nil {
		slog.Error("While loading Q2 filter config", "err", err)
		return 1
	}
	healthSrv, err := healthcheck.StartFromEnv()
	if err != nil {
		slog.Error("While starting Q2 filter healthcheck server", "err", err)
		return 1
	}
	defer healthSrv.CloseAndLog()
	worker, err := q2filter.NewFilter(workerConfig, healthSrv.MarkError)
	if err != nil {
		slog.Error("While initializing Q2 filter", "err", err)
		return 1
	}
	if err := worker.Run(); err != nil {
		slog.Error("Q2 filter stopped with error", "err", err)
		return 1
	}
	return 0
}

func main() {
	os.Exit(run())
}
