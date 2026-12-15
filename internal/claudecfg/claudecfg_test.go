package claudecfg

import (
	"os"
	"path/filepath"
	"testing"
)

func write(t *testing.T, dir, name, content string) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(dir, name), []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
}

func TestScan(t *testing.T) {
	dir := t.TempDir()
	write(t, dir, "settings.json", `{
		"env": {
			"ANTHROPIC_AUTH_TOKEN": "tok-main",
			"ANTHROPIC_BASE_URL": "https://relay.example.com/anthropic/",
			"API_TIMEOUT_MS": "3000000"
		},
		"model": "opus[1m]"
	}`)
	write(t, dir, "settings_wanghao.json", `{
		"env": {
			"ANTHROPIC_API_KEY": "tok-wanghao",
			"ANTHROPIC_BASE_URL": "https://other.example.com",
			"ANTHROPIC_MODEL": "claude-sonnet-4"
		}
	}`)
	write(t, dir, "settings_empty.json", `{"permissions":{"allow":[]}}`)    // no upstream → skipped
	write(t, dir, "settings_broken.json", `{not json`)                      // unparseable → skipped
	write(t, dir, "unrelated.json", `{"env":{"ANTHROPIC_AUTH_TOKEN":"x"}}`) // not settings* → ignored

	cands, err := Scan(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(cands) != 2 {
		t.Fatalf("want 2 candidates, got %d: %+v", len(cands), cands)
	}

	// sorted: settings.json first
	main := cands[0]
	if main.Name != "claude" || main.Priority != 10 || main.Endpoint != "https://relay.example.com/anthropic" {
		t.Fatalf("main candidate wrong: %+v", main)
	}
	if main.APIKey != "tok-main" {
		t.Fatalf("token not picked: %+v", main)
	}
	if main.ModelName != "opus" || len(main.Aliases) != 1 || main.Aliases[0] != "opus[1m]" {
		t.Fatalf("model cleaning wrong: %q %v", main.ModelName, main.Aliases)
	}
	if main.Source != "claude:settings.json" {
		t.Fatalf("source wrong: %q", main.Source)
	}

	prof := cands[1]
	if prof.Name != "claude-wanghao" || prof.Priority != 5 || prof.ModelName != "claude-sonnet-4" {
		t.Fatalf("profile candidate wrong: %+v", prof)
	}
	if prof.APIKey != "tok-wanghao" {
		t.Fatalf("ANTHROPIC_API_KEY not picked: %+v", prof)
	}
}

func TestChannelIdentity(t *testing.T) {
	cases := map[string][2]any{
		"settings.json":         {"claude", 10},
		"settings.local.json":   {"claude-local", 9},
		"settings_me.json":      {"claude-me", 5},
		"settings_wanghao.json": {"claude-wanghao", 5},
	}
	for file, want := range cases {
		name, prio := channelIdentity(file)
		if name != want[0] || prio != want[1] {
			t.Errorf("channelIdentity(%q) = (%q,%d), want (%q,%d)", file, name, prio, want[0], want[1])
		}
	}
}

func TestCleanModel(t *testing.T) {
	m, _, a := cleanModel("")
	if m != "" || a != nil {
		t.Fatalf("empty: %q %v", m, a)
	}
	m, _, a = cleanModel("claude-sonnet-4")
	if m != "claude-sonnet-4" || a != nil {
		t.Fatalf("plain: %q %v", m, a)
	}
	m, _, a = cleanModel("opus[1m]")
	if m != "opus" || len(a) != 1 || a[0] != "opus[1m]" {
		t.Fatalf("opus[1m]: m=%q a=%v", m, a)
	}
	if m != "opus" || len(a) != 1 || a[0] != "opus[1m]" {
		t.Fatalf("suffixed: %q %v", m, a)
	}
	// 逗号多模型：不分主次，全部进 models（主模型名留空）；后缀清理各自生效
	m, rest, a := cleanModel("opus5,claude-opus-5,haiku[1m]")
	if m != "" {
		t.Fatalf("multi name = %q, want empty", m)
	}
	if len(rest) != 3 || rest[0] != "opus5" || rest[1] != "claude-opus-5" || rest[2] != "haiku" {
		t.Fatalf("multi models = %v", rest)
	}
	if len(a) != 1 || a[0] != "haiku[1m]" {
		t.Fatalf("multi aliases = %v, want [haiku[1m]]", a)
	}
	// 全逗号/空段
	if m2, rest2, _ := cleanModel(",,"); m2 != "" || rest2 != nil {
		t.Fatalf("empty parts: %q %v", m2, rest2)
	}
}
