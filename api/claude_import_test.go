package api

import (
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"

	"github.com/rlds/model-relay/store"
)

func TestImportPreservesManualModels(t *testing.T) {
	claudeDir := t.TempDir()
	mustWrite(t, filepath.Join(claudeDir, "settings.json"), `{
		"env": {"ANTHROPIC_AUTH_TOKEN":"tok-main","ANTHROPIC_BASE_URL":"https://main.example.com/anthropic"},
		"model": "opus5"
	}`)
	f := newFixture(t, 0, &atomic.Int64{})
	f.importClaude(t, claudeDir)

	// 运行期手工补充的模型（Claude Code 动态模型 id 场景）
	var ch *store.Channel
	for _, c := range f.listChannels(t) {
		if c.Name == "claude" {
			ch = &c
		}
	}
	if ch == nil {
		t.Fatal("claude channel missing")
	}
	_, err := f.st.UpdateChannel(&store.Channel{
		ID: ch.ID, Name: ch.Name, Provider: ch.Provider, ModelName: ch.ModelName,
		Models: store.StringList{"claude-opus-5"}, Aliases: ch.Aliases,
		Endpoint: ch.Endpoint, APIKey: ch.APIKey, Priority: ch.Priority,
		Weight: ch.Weight, MaxTokens: ch.MaxTokens, TimeoutSec: ch.TimeoutSec,
		Enabled: ch.Enabled, Source: ch.Source, CreatedAt: ch.CreatedAt, UpdatedAt: ch.UpdatedAt,
	})
	if err != nil {
		t.Fatal(err)
	}

	// 再次导入：手工模型必须保留（并集），配置声明的模型也在
	f.importClaude(t, claudeDir)
	for _, c := range f.listChannels(t) {
		if c.Name != "claude" {
			continue
		}
		if !c.Models.Contains("claude-opus-5") {
			t.Fatalf("manual model wiped by re-import: models=%v", c.Models)
		}
		if !c.Models.Contains("opus5") && c.ModelName != "opus5" {
			t.Fatalf("config model lost: name=%q models=%v", c.ModelName, c.Models)
		}
	}
}

func TestE2EClaudeImport(t *testing.T) {
	// Fake ~/.claude with a main settings + one profile.
	claudeDir := t.TempDir()
	mustWrite(t, filepath.Join(claudeDir, "settings.json"), `{
		"env": {"ANTHROPIC_AUTH_TOKEN":"tok-main","ANTHROPIC_BASE_URL":"https://main.example.com/anthropic"},
		"model": "opus[1m]"
	}`)
	mustWrite(t, filepath.Join(claudeDir, "settings_second.json"), `{
		"env": {"ANTHROPIC_AUTH_TOKEN":"tok-second","ANTHROPIC_BASE_URL":"https://second.example.com"}
	}`)

	f := newFixture(t, 0, &atomic.Int64{})

	// Import twice → idempotent. Note: the fixture already has a channel
	// named "claude", so settings.json upserts it (update) while the
	// profile file creates claude-second.
	rep1 := f.importClaude(t, claudeDir)
	if len(rep1.Created) != 1 || len(rep1.Updated) != 1 || rep1.Scanned != 2 {
		t.Fatalf("first import: %+v", rep1)
	}
	rep2 := f.importClaude(t, claudeDir)
	if len(rep2.Updated) != 2 || len(rep2.Created) != 0 {
		t.Fatalf("second import should only update: %+v", rep2)
	}

	// The imported channel must exist with source/model/alias metadata.
	var claude *store.Channel
	for _, c := range f.listChannels(t) {
		if c.Name == "claude" {
			ch := c
			claude = &ch
		}
	}
	if claude == nil {
		t.Fatal("channel 'claude' not imported")
	}
	if claude.Source != "claude:settings.json" || claude.ModelName != "opus" || claude.Provider != "anthropic" {
		t.Fatalf("imported channel wrong: %+v", claude)
	}
	if claude.Source != "claude:settings.json" || claude.ModelName != "opus" || claude.Provider != "anthropic" {
		t.Fatalf("imported channel wrong: %+v", claude)
	}
	if !claude.Aliases.Contains("opus[1m]") {
		t.Fatalf("alias missing: %+v", claude.Aliases)
	}
	if claude.Endpoint != "https://main.example.com/anthropic" {
		t.Fatalf("endpoint trailing slash not trimmed: %q", claude.Endpoint)
	}
}

func mustWrite(t *testing.T, path, content string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
}

func (f *fixture) importClaude(t *testing.T, dir string) *ImportReport {
	t.Helper()
	resp := f.doAdmin(t, "POST", "/admin/import/claude?dir="+dir, nil)
	b, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != 200 {
		t.Fatalf("import: %d %s", resp.StatusCode, b)
	}
	var rep ImportReport
	if err := json.Unmarshal(b, &rep); err != nil {
		t.Fatal(err)
	}
	return &rep
}

func (f *fixture) listChannels(t *testing.T) []store.Channel {
	t.Helper()
	resp := f.doAdmin(t, "GET", "/admin/channels", nil)
	var out struct {
		Channels []store.Channel `json:"channels"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&out)
	resp.Body.Close()
	return out.Channels
}
