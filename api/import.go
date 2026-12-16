package api

import (
	"net/http"

	"github.com/rlds/model-relay/claudecfg"
	"github.com/rlds/model-relay/store"
)

// ImportReport is the JSON result of a ~/.claude import run.
type ImportReport struct {
	Dir      string   `json:"dir"`
	Scanned  int      `json:"scanned"`
	Created  []string `json:"created"`
	Updated  []string `json:"updated"`
	Skipped  []string `json:"skipped"`
	Channels int      `json:"channels_total"`
}

// ImportFromClaude scans the Claude config dir and upserts channels.
// It is safe to call at startup and from the admin endpoint.
func (s *Server) ImportFromClaude(dir string) (*ImportReport, error) {
	cands, err := claudecfg.Scan(dir)
	if err != nil {
		return nil, err
	}
	rep := &ImportReport{Dir: dir, Scanned: len(cands)}
	for _, c := range cands {
		ch := &store.Channel{
			Name:      c.Name,
			Provider:  "anthropic",
			ModelName: c.ModelName,
			Models:    store.StringList(c.Models),
			Aliases:   store.StringList(c.Aliases),
			Endpoint:  c.Endpoint,
			APIKey:    c.APIKey,
			Priority:  c.Priority,
			Weight:    1,
			MaxTokens: 4096,
			Enabled:   true,
			Source:    c.Source,
		}
		created, err := s.st.UpsertChannelByName(ch)
		if err != nil {
			rep.Skipped = append(rep.Skipped, c.Name+" ("+err.Error()+")")
			continue
		}
		if created {
			rep.Created = append(rep.Created, c.Name)
		} else {
			rep.Updated = append(rep.Updated, c.Name)
		}
		if ex, err := s.st.FindChannelByName(ch.Name); err == nil {
			s.gw.Breaker.Forget(ex.ID)
		}
	}
	chs, err := s.st.ListChannels()
	if err == nil {
		rep.Channels = len(chs)
	}
	return rep, nil
}

// handleImportClaude serves POST /admin/import/claude.
func (s *Server) handleImportClaude(w http.ResponseWriter, r *http.Request) {
	dir := r.URL.Query().Get("dir")
	if dir == "" {
		dir = s.cfg.ResolvedClaudeDir()
	}
	if dir == "" {
		writeError(w, 400, "openai", "cannot resolve claude config dir (set --claude-dir or claude_dir)")
		return
	}
	rep, err := s.ImportFromClaude(dir)
	if err != nil {
		writeError(w, 500, "openai", err.Error())
		return
	}
	writeJSON(w, 200, rep)
}
