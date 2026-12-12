package config

import (
	"maps"
	"os"
	"testing"
)

func TestLoadOverridesOnlySetEnvironmentVariables(t *testing.T) {
	t.Chdir(t.TempDir())
	if err := os.Mkdir("config", 0755); err != nil {
		t.Fatal(err)
	}
	data := `{
		"listen_addr": "127.0.0.1:8000",
		"cpu_url": "http://127.0.0.1:8001",
		"memoria_url": "http://127.0.0.1:8002",
		"alpha": 0.5,
		"multiprogramming_degree": 4
	}`
	if err := os.WriteFile("config/kernel.json", []byte(data), 0644); err != nil {
		t.Fatal(err)
	}
	t.Setenv("KERNEL_LISTEN_ADDR", ":9000")
	t.Setenv("CPU_URL", "http://cpu:8001")
	t.Setenv("MULTIPROGRAMMING_DEGREE", "6")
	for _, key := range []string{"MEMORIA_URL", "ALPHA"} {
		t.Setenv(key, "")
		if err := os.Unsetenv(key); err != nil {
			t.Fatal(err)
		}
	}

	got, err := Load("kernel")
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]string{
		"listen_addr":             ":9000",
		"cpu_url":                 "http://cpu:8001",
		"memoria_url":             "http://127.0.0.1:8002",
		"alpha":                   "0.5",
		"multiprogramming_degree": "6",
	}
	if !maps.Equal(got, want) {
		t.Errorf("Load(\"kernel\") = %v, want %v", got, want)
	}
}
