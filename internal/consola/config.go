package consola

import "github.com/ezemati/tp-so-go/internal/config"

type Config struct {
	KernelURL string
}

func LoadConfig() (Config, error) {
	settings, err := config.Load("consola")
	if err != nil {
		return Config{}, err
	}
	return Config{KernelURL: settings["kernel_url"]}, nil
}
