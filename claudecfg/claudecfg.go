// Package claudecfg reads Claude Code configuration under ~/.claude and
// turns every upstream (ANTHROPIC_BASE_URL / ANTHROPIC_AUTH_TOKEN) found in
// settings*.json files into relay channel candidates. Profile files such as
// settings_me.json are treated as additional failover-capable channels.
package claudecfg

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
)

// Candidate is one importable channel derived from a Claude settings file.
type Candidate struct {
	// Name is a stable channel name, e.g. "claude" (main settings.json) or
	// "claude-wanghao" (settings_wanghao.json).
	Name string
	// Source records provenance, e.g. "claude:settings_wanghao.json".
	Source string
	// File is the absolute settings file path.
	File string
	// Endpoint is ANTHROPIC_BASE_URL (defaults to the official API).
	Endpoint string
	// APIKey is ANTHROPIC_AUTH_TOKEN or ANTHROPIC_API_KEY.
	APIKey string
	// ModelName is the model configured in the file (bracket suffixes such
	// as "opus[1m]" are cleaned to "opus").
	ModelName string
	// Models 是逗号分隔声明里的其余模型（写入渠道 models 列表）。
	Models []string
	// Aliases keeps the original model spelling so clients can request
	// either form.
	Aliases []string
	// Priority: 10 for the main settings.json, 5 for profile variants.
	Priority int
}

// claudeSettings models the subset of Claude Code settings.json we need.
type claudeSettings struct {
	Env   map[string]string `json:"env"`
	Model string            `json:"model"`
}

// DefaultDir returns ~/.claude.
func DefaultDir() string {
	home, err := os.UserHomeDir()
	if err != nil {
		return ".claude"
	}
	return filepath.Join(home, ".claude")
}

// Scan reads every settings*.json in dir and returns import candidates.
// Files without any auth token are skipped (nothing to import).
func Scan(dir string) ([]*Candidate, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, fmt.Errorf("read claude dir %s: %w", dir, err)
	}
	var names []string
	for _, e := range entries {
		n := e.Name()
		if e.IsDir() || !strings.HasPrefix(n, "settings") || !strings.HasSuffix(n, ".json") {
			continue
		}
		names = append(names, n)
	}
	sort.Strings(names) // deterministic; settings.json sorts before settings_*

	var out []*Candidate
	for _, n := range names {
		c, perr := parseFile(filepath.Join(dir, n))
		if perr != nil {
			continue // unreadable/unparseable files are skipped silently
		}
		if c != nil {
			out = append(out, c)
		}
	}
	return out, nil
}

func parseFile(path string) (*Candidate, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var st claudeSettings
	if err := json.Unmarshal(raw, &st); err != nil {
		return nil, err
	}

	token := strings.TrimSpace(st.Env["ANTHROPIC_AUTH_TOKEN"])
	if token == "" {
		token = strings.TrimSpace(st.Env["ANTHROPIC_API_KEY"])
	}
	base := strings.TrimSpace(st.Env["ANTHROPIC_BASE_URL"])
	if token == "" && base == "" {
		return nil, nil // not an upstream-bearing settings file
	}
	if base == "" {
		base = "https://api.anthropic.com"
	}
	base = strings.TrimRight(base, "/")
	if isSelfEndpoint(base) {
		return nil, nil // 指向中继自身的配置：跳过，避免渠道自环
	}

	model := strings.TrimSpace(st.Env["ANTHROPIC_MODEL"])
	if model == "" {
		model = strings.TrimSpace(st.Model)
	}
	modelName, extraModels, aliases := cleanModel(model)
	if modelName == "" {
		modelName = "claude" // generic upstream model id fallback
	}

	file := filepath.Base(path)
	name, priority := channelIdentity(file)

	return &Candidate{
		Name:      name,
		Source:    "claude:" + file,
		File:      path,
		Endpoint:  base,
		APIKey:    token,
		ModelName: modelName,
		Models:    extraModels,
		Aliases:   aliases,
		Priority:  priority,
	}, nil
}

// isSelfEndpoint 判断 base 是否指向本中继（127.0.0.1/localhost + 自身端口
// 由调用方注入判断，这里只识别回环地址形态；端口比对由 Scan 调用方完成）。
func isSelfEndpoint(base string) bool {
	u := strings.ToLower(base)
	return strings.Contains(u, "//127.0.0.1") || strings.Contains(u, "//localhost")
}

// channelIdentity maps a settings file to (channel name, priority).
func channelIdentity(file string) (string, int) {
	switch strings.ToLower(file) {
	case "settings.json":
		return "claude", 10
	case "settings.local.json":
		return "claude-local", 9
	default:
		prof := strings.TrimSuffix(strings.TrimPrefix(strings.ToLower(file), "settings_"), ".json")
		if prof == "" {
			prof = strings.TrimSuffix(strings.TrimPrefix(strings.ToLower(file), "settings"), ".json")
		}
		return "claude-" + prof, 5
	}
}

// cleanModel 归一化 Claude 配置里的模型声明：
//   - 去掉上下文后缀：opus[1m] → opus，原拼写进 aliases 保证双写都能路由
//   - 逗号分隔的多模型（如 "opus5,claude-opus-5"）不分主次，全部进 models
//     列表，渠道即"多模型端点"：请求其中任意一个都原样发往上游；
//     不拆分会把整串写进 model_name，路由等值匹配失败 → "no available channel"
//
// 返回 (主模型名, models 列表, aliases)。单模型时主模型名即该模型；
// 多模型时主模型名留空（以 models 列表为准，auto 请求落到 Models[0]）。
func cleanModel(model string) (string, []string, []string) {
	var models []string
	var aliases []string
	for _, part := range strings.Split(model, ",") {
		p := strings.TrimSpace(part)
		if p == "" {
			continue
		}
		c := cleanOne(p)
		if c == "" {
			continue
		}
		if !containsStr(models, c) {
			models = append(models, c)
		}
		if p != c && !containsStr(aliases, p) {
			aliases = append(aliases, p) // opus[1m]/haiku[1m] 原拼写可路由
		}
	}
	if len(models) == 0 {
		return "", nil, nil
	}
	if len(models) == 1 {
		return models[0], nil, aliases
	}
	return "", models, aliases
}

func containsStr(list []string, s string) bool {
	for _, v := range list {
		if v == s {
			return true
		}
	}
	return false
}

// cleanOne 去单个模型声明的 [1m] 类上下文后缀。
func cleanOne(model string) string {
	cleaned := strings.TrimSpace(model)
	if i := strings.IndexByte(cleaned, '['); i > 0 {
		cleaned = strings.TrimSpace(cleaned[:i])
	}
	return cleaned
}
