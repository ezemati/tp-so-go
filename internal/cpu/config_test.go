package cpu

import "testing"

func TestLoadConfigTLBReplacement(t *testing.T) {
	t.Chdir("../..")
	t.Setenv("TLB_REPLACEMENT", "lru")
	if cfg, err := LoadConfig(); err != nil || cfg.TLBReplacement != "LRU" {
		t.Fatalf("got %q, %v", cfg.TLBReplacement, err)
	}
	t.Setenv("TLB_REPLACEMENT", "MRU")
	if _, err := LoadConfig(); err == nil {
		t.Fatal("accepted an unknown algorithm")
	}
}
