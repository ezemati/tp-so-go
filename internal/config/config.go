package config

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

func Load(module string) (map[string]string, error) {
	path := filepath.Join("config", module+".json")
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}

	var rawSettings map[string]json.RawMessage
	if err := json.Unmarshal(data, &rawSettings); err != nil {
		return nil, fmt.Errorf("decode %s: %w", path, err)
	}

	settings := make(map[string]string, len(rawSettings))
	for key, rawValue := range rawSettings {
		var value string
		if err := json.Unmarshal(rawValue, &value); err != nil {
			var number json.Number
			if err := json.Unmarshal(rawValue, &number); err != nil {
				return nil, fmt.Errorf("decode %s: %s must be a string or number: %w", path, key, err)
			}
			value = number.String()
		}

		envKey := strings.ToUpper(key)
		if key == "listen_addr" {
			envKey = strings.ToUpper(module) + "_" + envKey
		}
		if override, ok := os.LookupEnv(envKey); ok {
			value = override
		}
		settings[key] = value
	}
	return settings, nil
}

func ReadInts(settings map[string]string, fields map[string]*int) error {
	for key, field := range fields {
		value, err := strconv.Atoi(settings[key])
		if err != nil {
			return fmt.Errorf("%s: %w", key, err)
		}
		if value < 0 {
			return fmt.Errorf("%s must be non-negative", key)
		}
		*field = value
	}
	return nil
}
