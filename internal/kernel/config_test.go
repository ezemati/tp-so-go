package kernel

import "testing"

func TestLoadConfigSchedulingAlgorithm(t *testing.T) {
	t.Chdir("../..")
	t.Setenv("SCHEDULING_ALGORITHM", "srt")
	if cfg, err := LoadConfig(); err != nil || cfg.SchedulingAlgorithm != "SRT" {
		t.Fatalf("got %q, %v", cfg.SchedulingAlgorithm, err)
	}
	t.Setenv("SCHEDULING_ALGORITHM", "SRTF")
	if _, err := LoadConfig(); err == nil {
		t.Fatal("accepted an unknown algorithm")
	}
}
