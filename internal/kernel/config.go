package kernel

import (
	"fmt"
	"strconv"
	"strings"

	"github.com/ezemati/tp-so-go/internal/config"
)

type Config struct {
	ListenAddr             string
	CPUURL                 string
	MemoriaURL             string
	SchedulingAlgorithm    string
	InitialEstimateMS      int
	Alpha                  float64
	MultiprogrammingDegree int
	MaxBlockedTimeMS       int
}

func LoadConfig() (Config, error) {
	settings, err := config.Load("kernel")
	if err != nil {
		return Config{}, err
	}
	alpha, err := strconv.ParseFloat(settings["alpha"], 64)
	if err != nil {
		return Config{}, fmt.Errorf("alpha: %w", err)
	}
	if alpha < 0 || alpha > 1 {
		return Config{}, fmt.Errorf("alpha must be between 0 and 1")
	}
	cfg := Config{
		ListenAddr:          settings["listen_addr"],
		CPUURL:              settings["cpu_url"],
		MemoriaURL:          settings["memoria_url"],
		SchedulingAlgorithm: strings.ToUpper(settings["scheduling_algorithm"]),
		Alpha:               alpha,
	}
	if cfg.SchedulingAlgorithm != "FIFO" && cfg.SchedulingAlgorithm != "SRT" {
		return Config{}, fmt.Errorf("invalid scheduling_algorithm %q: expected FIFO or SRT", cfg.SchedulingAlgorithm)
	}
	if err := config.ReadInts(settings, map[string]*int{
		"initial_estimate_ms":     &cfg.InitialEstimateMS,
		"multiprogramming_degree": &cfg.MultiprogrammingDegree,
		"max_blocked_time_ms":     &cfg.MaxBlockedTimeMS,
	}); err != nil {
		return Config{}, err
	}
	return cfg, nil
}
