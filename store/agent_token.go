package store

import (
	"database/sql"
	"errors"
	"fmt"
	"time"
)

// AgentRelayToken 绑定 Agent 与其 relay token；secret 以密文保存，不通过 API 返回。
type AgentRelayToken struct {
	ID            int64  `json:"id"`
	AgentNickname string `json:"agent_nickname"`
	RelayTokenID  int64  `json:"relay_token_id"`
	TokenPrefix   string `json:"token_prefix"`
	SecretCipher  []byte `json:"-"`
	AllowedModels string `json:"allowed_models"`
	BaseURL       string `json:"base_url"`
	Status        string `json:"status"`
	CreatedAt     string `json:"created_at"`
	UpdatedAt     string `json:"updated_at"`
	RevokedAt     string `json:"revoked_at,omitempty"`
}

const agentTokenCols = `id,agent_nickname,relay_token_id,token_prefix,secret_cipher,allowed_models,base_url,status,created_at,updated_at,COALESCE(revoked_at,'')`

func (s *Store) CreateAgentRelayToken(rec *AgentRelayToken) error {
	if rec == nil || rec.AgentNickname == "" || rec.RelayTokenID == 0 {
		return fmt.Errorf("agent token record incomplete")
	}
	if rec.Status == "" {
		rec.Status = "active"
	}
	now := time.Now().UTC().Format(time.RFC3339)
	if rec.CreatedAt == "" {
		rec.CreatedAt = now
	}
	rec.UpdatedAt = now
	res, err := s.db.Exec(`INSERT INTO agent_relay_tokens
		(agent_nickname,relay_token_id,token_prefix,secret_cipher,allowed_models,base_url,status,created_at,updated_at,revoked_at)
		VALUES(?,?,?,?,?,?,?,?,?,NULL)
		ON CONFLICT(agent_nickname) DO UPDATE SET
		 relay_token_id=excluded.relay_token_id, token_prefix=excluded.token_prefix,
		 secret_cipher=excluded.secret_cipher, allowed_models=excluded.allowed_models,
		 base_url=excluded.base_url, status='active', updated_at=excluded.updated_at, revoked_at=NULL`,
		rec.AgentNickname, rec.RelayTokenID, rec.TokenPrefix, rec.SecretCipher, rec.AllowedModels,
		rec.BaseURL, rec.Status, rec.CreatedAt, rec.UpdatedAt)
	if err != nil {
		return err
	}
	rec.ID, _ = res.LastInsertId()
	return nil
}

func (s *Store) GetAgentRelayToken(agentNickname string) (*AgentRelayToken, error) {
	row := s.db.QueryRow(`SELECT `+agentTokenCols+` FROM agent_relay_tokens WHERE agent_nickname=?`, agentNickname)
	var r AgentRelayToken
	err := row.Scan(&r.ID, &r.AgentNickname, &r.RelayTokenID, &r.TokenPrefix, &r.SecretCipher,
		&r.AllowedModels, &r.BaseURL, &r.Status, &r.CreatedAt, &r.UpdatedAt, &r.RevokedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	return &r, nil
}

func (s *Store) RevokeAgentRelayToken(agentNickname string) error {
	now := time.Now().UTC().Format(time.RFC3339)
	_, err := s.db.Exec(`UPDATE agent_relay_tokens SET status='revoked',revoked_at=?,updated_at=? WHERE agent_nickname=?`,
		now, now, agentNickname)
	return err
}

// AgentNicknameByRelayTokenID 根据 relay token id 找绑定 Agent，用于请求日志/用量归属。
func (s *Store) AgentNicknameByRelayTokenID(relayTokenID int64) (string, error) {
	if relayTokenID <= 0 {
		return "", ErrNotFound
	}
	var nickname string
	err := s.db.QueryRow(`SELECT agent_nickname FROM agent_relay_tokens WHERE relay_token_id=? AND status='active' LIMIT 1`, relayTokenID).Scan(&nickname)
	if errors.Is(err, sql.ErrNoRows) {
		return "", ErrNotFound
	}
	return nickname, err
}
