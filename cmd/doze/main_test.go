package main

import (
	"strings"
	"testing"
)

func TestProviderChoice(t *testing.T) {
	for _, v := range []string{"E2B_API_KEY", "TENSORLAKE_API_KEY", "VERCEL_TOKEN"} {
		t.Setenv(v, "")
	}
	for name, want := range map[string]string{"e2b": "E2B_API_KEY", "tensorlake": "TENSORLAKE_API_KEY", "vercel": "VERCEL_PROJECT_ID",
		"other": "must be substrate, e2b, modal, tensorlake or vercel"} {
		t.Setenv("DOZE_PROVIDER", name)
		if err := run(t.Context(), []string{"ls"}); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: %v", name, err)
		}
	}
	t.Setenv("E2B_API_KEY", "key")
	t.Setenv("DOZE_PROVIDER", "e2b")
	if err := run(t.Context(), []string{"ls", "--context", "x"}); err == nil || !strings.Contains(err.Error(), "--context is for") {
		t.Error(err)
	}
}
