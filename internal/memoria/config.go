package memoria

import (
	"fmt"
	"strings"

	"github.com/ezemati/tp-so-go/internal/config"
)

type Config struct {
	ListenAddr           string
	MemorySizeBytes      int
	PageSizeBytes        int
	EntriesPerTable      int
	MemoryDelayMS        int
	ReplacementAlgorithm string
	FramesPerProcess     int
	SwapDelayMS          int
	SwapPath             string
}

func LoadConfig() (Config, error) {
	settings, err := config.Load("memoria")
	if err != nil {
		return Config{}, err
	}
	cfg := Config{
		ListenAddr:           settings["listen_addr"],
		ReplacementAlgorithm: settings["replacement_algorithm"],
		SwapPath:             settings["swap_path"],
	}
	if !strings.EqualFold(cfg.ReplacementAlgorithm, "CLOCK") && !strings.EqualFold(cfg.ReplacementAlgorithm, "CLOCK-M") {
		return Config{}, fmt.Errorf("invalid replacement_algorithm %q: expected CLOCK or CLOCK-M", cfg.ReplacementAlgorithm)
	}
	if err := config.ReadInts(settings, map[string]*int{
		"memory_size_bytes":  &cfg.MemorySizeBytes,
		"page_size_bytes":    &cfg.PageSizeBytes,
		"entries_per_table":  &cfg.EntriesPerTable,
		"memory_delay_ms":    &cfg.MemoryDelayMS,
		"frames_per_process": &cfg.FramesPerProcess,
		"swap_delay_ms":      &cfg.SwapDelayMS,
	}); err != nil {
		return Config{}, err
	}
	return cfg, nil
}
