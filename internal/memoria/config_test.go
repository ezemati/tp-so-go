package memoria

import "testing"

func TestLoadConfigReplacementAlgorithm(t *testing.T) {
	t.Chdir("../..")
	t.Setenv("REPLACEMENT_ALGORITHM", "clock-m")
	if cfg, err := LoadConfig(); err != nil || cfg.ReplacementAlgorithm != "CLOCK-M" {
		t.Fatalf("got %q, %v", cfg.ReplacementAlgorithm, err)
	}
	t.Setenv("REPLACEMENT_ALGORITHM", "NRU")
	if _, err := LoadConfig(); err == nil {
		t.Fatal("accepted an unknown algorithm")
	}
}
