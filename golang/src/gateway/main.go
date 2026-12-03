package main

import (
	"fmt"
	"log/slog"
	"os"
	"time"

	"trabajo-final-distribuidos/common/config"
	"trabajo-final-distribuidos/common/healthcheck"
	"trabajo-final-distribuidos/common/logger"
	"trabajo-final-distribuidos/common/messageprotocol/inner"
	"trabajo-final-distribuidos/gateway/gateway"
)

func loadConfig() (gateway.GatewayConfig, error) {
	id, err := config.RequiredString("ID")
	if err != nil {
		return gateway.GatewayConfig{}, err
	}

	dataDir, err := config.RequiredString("DATA_DIR")
	if err != nil {
		return gateway.GatewayConfig{}, err
	}

	serverHost, err := config.RequiredString("SERVER_HOST")
	if err != nil {
		return gateway.GatewayConfig{}, err
	}

	serverPort, err := config.RequiredString("SERVER_PORT")
	if err != nil {
		return gateway.GatewayConfig{}, err
	}

	momHost, err := config.RequiredString("MOM_HOST")
	if err != nil {
		return gateway.GatewayConfig{}, err
	}

	momPort, err := config.RequiredInt("MOM_PORT")
	if err != nil {
		return gateway.GatewayConfig{}, err
	}

	expectedQueries, err := config.OptionalInt("EXPECTED_QUERIES", 5)
	if err != nil {
		return gateway.GatewayConfig{}, err
	}

	q1FilterAmount, err := config.OptionalInt("Q1_FILTER_AMOUNT", 1)
	if err != nil {
		return gateway.GatewayConfig{}, err
	}
	if q1FilterAmount < 1 {
		return gateway.GatewayConfig{}, fmt.Errorf("Q1_FILTER_AMOUNT must be positive")
	}
	q2FilterAmount, err := config.OptionalInt("Q2_FILTER_AMOUNT", 1)
	if err != nil {
		return gateway.GatewayConfig{}, err
	}
	if q2FilterAmount < 1 {
		return gateway.GatewayConfig{}, fmt.Errorf("Q2_FILTER_AMOUNT must be positive")
	}
	q2FetcherAmount, err := config.OptionalInt("Q2_FETCHER_AMOUNT", 1)
	if err != nil {
		return gateway.GatewayConfig{}, err
	}
	if q2FetcherAmount < 1 {
		return gateway.GatewayConfig{}, fmt.Errorf("Q2_FETCHER_AMOUNT must be positive")
	}

	q5FilterAmount, err := config.OptionalInt("Q5_FILTER_AMOUNT", 1)
	if err != nil {
		return gateway.GatewayConfig{}, err
	}

	q3JoinAmount, err := config.OptionalInt("Q3_JOIN_AMOUNT", 1)
	if err != nil {
		return gateway.GatewayConfig{}, err
	}
	if q3JoinAmount < 1 {
		return gateway.GatewayConfig{}, fmt.Errorf("Q3_JOIN_AMOUNT must be positive")
	}

	resultsPrefetch, err := config.OptionalInt("RESULTS_PREFETCH", 100)
	if err != nil {
		return gateway.GatewayConfig{}, err
	}
	if resultsPrefetch < 1 || resultsPrefetch > 65535 {
		return gateway.GatewayConfig{}, fmt.Errorf("RESULTS_PREFETCH must be between 1 and 65535")
	}

	writeTimeoutSec, err := config.OptionalInt("CLIENT_WRITE_TIMEOUT_SEC", 30)
	if err != nil {
		return gateway.GatewayConfig{}, err
	}
	if writeTimeoutSec < 1 {
		return gateway.GatewayConfig{}, fmt.Errorf("CLIENT_WRITE_TIMEOUT_SEC must be positive")
	}

	ackTimeoutSec, err := config.OptionalInt("CLIENT_ACK_TIMEOUT_SEC", 60)
	if err != nil {
		return gateway.GatewayConfig{}, err
	}
	if ackTimeoutSec < 1 {
		return gateway.GatewayConfig{}, fmt.Errorf("CLIENT_ACK_TIMEOUT_SEC must be positive")
	}

	batchReadTimeoutSec, err := config.OptionalInt("CLIENT_BATCH_READ_TIMEOUT_SEC", 120)
	if err != nil {
		return gateway.GatewayConfig{}, err
	}
	if batchReadTimeoutSec < 1 {
		return gateway.GatewayConfig{}, fmt.Errorf("CLIENT_BATCH_READ_TIMEOUT_SEC must be positive")
	}

	return gateway.GatewayConfig{
		ID:                     id,
		ServerHost:             serverHost,
		ServerPort:             serverPort,
		DataDir:                dataDir,
		MOMHost:                momHost,
		MOMPort:                momPort,
		Q1FilterAmount:         q1FilterAmount,
		Q2FilterAmount:         q2FilterAmount,
		Q2FetcherAmount:        q2FetcherAmount,
		ExpectedQueries:        expectedQueries,
		ExpectedEOFs:           map[inner.QueryID]int{inner.Q3: q3JoinAmount, inner.Q5: q5FilterAmount},
		ResultsPrefetch:        resultsPrefetch,
		ClientWriteTimeout:     time.Duration(writeTimeoutSec) * time.Second,
		ClientAckTimeout:       time.Duration(ackTimeoutSec) * time.Second,
		ClientBatchReadTimeout: time.Duration(batchReadTimeoutSec) * time.Second,
	}, nil
}

func run() int {
	logger.Setup()

	workerConfig, err := loadConfig()
	if err != nil {
		slog.Error("While loading gateway config", "err", err)
		return 1
	}

	server, err := gateway.NewGateway(workerConfig)
	if err != nil {
		slog.Error("While initializing gateway", "err", err)
		return 1
	}

	healthSrv, err := healthcheck.StartFromEnv()
	if err != nil {
		slog.Error("While starting gateway healthcheck server", "err", err)
		return 1
	}
	defer healthSrv.CloseAndLog()

	if err := server.Run(); err != nil {
		slog.Error("Gateway stopped with error", "err", err)
		return 1
	}
	return 0
}

func main() {
	os.Exit(run())
}
