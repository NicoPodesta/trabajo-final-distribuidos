package logger

import (
	"log/slog"
	"os"
	"time"
)

const buenosAiresOffsetSec = -3 * 60 * 60

func Setup() {
	time.Local = time.FixedZone("ART", buenosAiresOffsetSec)

	level := slog.LevelInfo
	if value := os.Getenv("LOG_LEVEL"); value != "" {
		if err := level.UnmarshalText([]byte(value)); err != nil {
			slog.Warn("Invalid LOG_LEVEL, using info", "value", value, "err", err)
		}
	}
	slog.SetLogLoggerLevel(level)
}
