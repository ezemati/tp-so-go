package cpu

import (
	"fmt"
	"strings"

	"github.com/ezemati/tp-so-go/internal/config"
)

type Config struct {
	ListenAddr     string
	KernelURL      string
	MemoriaURL     string
	TLBEntries     int
	TLBReplacement string
	NoopDelayMS    int
}

func LoadConfig() (Config, error) {
	settings, err := config.Load("cpu")
	if err != nil {
		return Config{}, err
	}
	cfg := Config{
		ListenAddr:     settings["listen_addr"],
		KernelURL:      settings["kernel_url"],
		MemoriaURL:     settings["memoria_url"],
		TLBReplacement: settings["tlb_replacement"],
	}
	if !strings.EqualFold(cfg.TLBReplacement, "FIFO") && !strings.EqualFold(cfg.TLBReplacement, "LRU") {
		return Config{}, fmt.Errorf("invalid tlb_replacement %q: expected FIFO or LRU", cfg.TLBReplacement)
	}
	if err := config.ReadInts(settings, map[string]*int{
		"tlb_entries":   &cfg.TLBEntries,
		"noop_delay_ms": &cfg.NoopDelayMS,
	}); err != nil {
		return Config{}, err
	}
	return cfg, nil
}
