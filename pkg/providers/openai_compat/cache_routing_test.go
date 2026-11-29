package openai_compat

import (
	"net/http"
	"testing"
)

func TestApplyCacheRoutingHeader(t *testing.T) {
	cases := []struct {
		name    string
		apiBase string
		options map[string]any
		want    string
	}{
		{"xai with key", "https://api.x.ai/v1", map[string]any{"prompt_cache_key": "main"}, "main"},
		{"xai without key", "https://api.x.ai/v1", map[string]any{}, ""},
		{"xai blank key", "https://api.x.ai/v1", map[string]any{"prompt_cache_key": "  "}, ""},
		{"openai untouched", "https://api.openai.com/v1", map[string]any{"prompt_cache_key": "main"}, ""},
		{"lookalike host untouched", "https://api.x.ai.example.com/v1", map[string]any{"prompt_cache_key": "main"}, ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p := &Provider{apiBase: tc.apiBase}
			req, err := http.NewRequest(http.MethodPost, tc.apiBase+"/chat/completions", nil)
			if err != nil {
				t.Fatal(err)
			}
			p.applyCacheRoutingHeader(req, tc.options)
			if got := req.Header.Get("x-grok-conv-id"); got != tc.want {
				t.Fatalf("x-grok-conv-id = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestCustomHeaderOverridesCacheRouting(t *testing.T) {
	p := &Provider{apiBase: "https://api.x.ai/v1", customHeaders: map[string]string{"x-grok-conv-id": "pinned"}}
	req, _ := http.NewRequest(http.MethodPost, "https://api.x.ai/v1/chat/completions", nil)
	p.applyCacheRoutingHeader(req, map[string]any{"prompt_cache_key": "main"})
	p.applyCustomHeaders(req)
	if got := req.Header.Get("x-grok-conv-id"); got != "pinned" {
		t.Fatalf("x-grok-conv-id = %q, want pinned", got)
	}
}
