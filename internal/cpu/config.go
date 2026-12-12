package cpu

import "github.com/ezemati/tp-so-go/internal/config"

type Config struct {
	ListenAddr     string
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
		MemoriaURL:     settings["memoria_url"],
		TLBReplacement: settings["tlb_replacement"],
	}
	if err := config.ReadInts(settings, map[string]*int{
		"tlb_entries":   &cfg.TLBEntries,
		"noop_delay_ms": &cfg.NoopDelayMS,
	}); err != nil {
		return Config{}, err
	}
	return cfg, nil
}
