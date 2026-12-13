package main

import "testing"

func TestConfigFromEnv(t *testing.T) {
	t.Setenv("SINK_SECRET", "whsec_test")
	t.Setenv("SINK_ADDR", "127.0.0.1:5600")
	t.Setenv("SINK_MODE", "normal")
	addr, cfg, err := configFromEnv()
	if err != nil || addr != "127.0.0.1:5600" || cfg.Mode != "normal" {
		t.Fatalf("unexpected config: %s, %+v, %v", addr, cfg, err)
	}
	for _, tc := range []struct{ name, value string }{
		{"SINK_SECRET", ""}, {"SINK_ADDR", ":0"}, {"SINK_ADDR", ":+5600"},
		{"SINK_MODE", "unexpected"}, {"SINK_DELAY", "not-a-duration"}, {"SINK_STATUS", "no"},
		{"SINK_FAIL_EVERY", "not-a-number"},
	} {
		t.Run(tc.name+"="+tc.value, func(t *testing.T) {
			t.Setenv(tc.name, tc.value)
			if _, _, err := configFromEnv(); err == nil {
				t.Fatal("invalid setting accepted")
			}
		})
	}
}
