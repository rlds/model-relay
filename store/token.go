package store

import (
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"time"
)

// Token is a downstream API token handed to external callers
// (借鉴 one-api 的令牌体系：只存哈希，明文仅在创建时返回一次).
type Token struct {
	ID            int64      `json:"id"`
	Name          string     `json:"name"`
	KeyHash       string     `json:"-"` // sha256 of the secret; never exported
	KeyPrefix     string     `json:"key_prefix"`
	AllowedModels StringList `json:"allowed_models"` // empty = all models
	// RouteMode 渠道/模型切换方式：
	//   "" / "auto"     自动切换：按模型匹配候选，同优先级加权分摊，故障自动切换
	//   "failover"      渠道不可用时才切换：固定最高优先级渠道，不参与负载分摊
	//   "any"           全渠道全模型：所有启用渠道均为候选（各自用上游模型）
	RouteMode string `json:"route_mode"`
	ExpiresAt string `json:"expires_at"` // RFC3339, empty = never
	// PoolID 令牌绑定的模型池；0 = 历史令牌，路由时使用默认池。
	PoolID     int64  `json:"pool_id"`
	Enabled    bool   `json:"enabled"`
	CreatedAt  string `json:"created_at"`
	LastUsedAt string `json:"last_used_at"`
}

const tokenCols = `id,name,key_hash,key_prefix,allowed_models,route_mode,expires_at,enabled,created_at,last_used_at,pool_id`

// NewTokenSecret generates a fresh "sk-relay-…" secret.
func NewTokenSecret() (secret string, hash string, prefix string, err error) {
	buf := make([]byte, 18)
	if _, err := rand.Read(buf); err != nil {
		return "", "", "", err
	}
	suffix := hex.EncodeToString(buf) // 36 chars
	secret = "sk-relay-" + suffix
	hash = HashToken(secret)
	prefix = secret[:len("sk-relay-")+8] + "…" // display form
	return secret, hash, prefix, nil
}

// HashToken returns the sha256 hex digest used for token storage/lookup.
func HashToken(secret string) string {
	sum := sha256.Sum256([]byte(secret))
	return hex.EncodeToString(sum[:])
}

func scanToken(row interface{ Scan(...any) error }) (*Token, error) {
	var t Token
	var enabled int
	err := row.Scan(&t.ID, &t.Name, &t.KeyHash, &t.KeyPrefix, &t.AllowedModels, &t.RouteMode,
		&t.ExpiresAt, &enabled, &t.CreatedAt, &t.LastUsedAt, &t.PoolID)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	t.Enabled = enabled != 0
	return &t, nil
}

// CreateToken inserts a token and returns (record, secret, error).
// If customSecret is empty a fresh "sk-relay-…" secret is generated;
// otherwise the provided secret is used (import scenario).
func (s *Store) CreateToken(name string, allowedModels StringList, routeMode, expiresAt, customSecret string) (*Token, string, error) {
	return s.CreateTokenInPool(name, allowedModels, routeMode, expiresAt, customSecret, 0)
}

// CreateTokenInPool 签发绑定指定池的令牌；poolID<=0 = 默认池。
func (s *Store) CreateTokenInPool(name string, allowedModels StringList, routeMode, expiresAt, customSecret string, poolID int64) (*Token, string, error) {
	secret := customSecret
	if secret == "" {
		var err error
		if secret, _, _, err = NewTokenSecret(); err != nil {
			return nil, "", err
		}
	}
	hash := HashToken(secret)
	prefix := secret
	if len(prefix) > len("sk-relay-")+8 {
		prefix = prefix[:len("sk-relay-")+8] + "…"
	}
	tnow := now()
	poolID = s.resolvePoolID(poolID)
	res, err := s.db.Exec(
		`INSERT INTO tokens(name,key_hash,key_prefix,allowed_models,route_mode,expires_at,enabled,created_at,pool_id)
		 VALUES(?,?,?,?,?,?,1,?,?)`,
		name, hash, prefix, allowedModels, routeMode, expiresAt, tnow, poolID)
	if err != nil {
		return nil, "", err
	}
	id, _ := res.LastInsertId()
	t, err := s.GetToken(id)
	if err != nil {
		return nil, "", err
	}
	return t, secret, nil
}

// GetToken fetches one token by id.
func (s *Store) GetToken(id int64) (*Token, error) {
	return scanToken(s.db.QueryRow(`SELECT `+tokenCols+` FROM tokens WHERE id=?`, id))
}

// ListTokens returns all tokens ordered by creation time.
func (s *Store) ListTokens() ([]*Token, error) {
	return s.listTokensFiltered(0)
}

// ListTokensByPool 返回指定池的令牌（管理台按池筛选）。
func (s *Store) ListTokensByPool(poolID int64) ([]*Token, error) {
	return s.listTokensFiltered(poolID)
}

func (s *Store) listTokensFiltered(poolID int64) ([]*Token, error) {
	where, args := s.poolFilter(poolID)
	rows, err := s.db.Query(`SELECT `+tokenCols+` FROM tokens`+where+` ORDER BY id ASC`, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []*Token
	for rows.Next() {
		t, err := scanToken(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, t)
	}
	return out, rows.Err()
}

// FindTokenBySecret resolves a presented bearer key to its record.
func (s *Store) FindTokenBySecret(secret string) (*Token, error) {
	return scanToken(s.db.QueryRow(`SELECT `+tokenCols+` FROM tokens WHERE key_hash=?`, HashToken(secret)))
}

// UpdateToken mutates name/allowed_models/expires_at/enabled.
func (s *Store) UpdateToken(t *Token) (*Token, error) {
	t.PoolID = s.resolvePoolID(t.PoolID)
	_, err := s.db.Exec(
		`UPDATE tokens SET name=?,allowed_models=?,route_mode=?,expires_at=?,enabled=?,pool_id=? WHERE id=?`,
		t.Name, t.AllowedModels, t.RouteMode, t.ExpiresAt, boolInt(t.Enabled), t.PoolID, t.ID)
	if err != nil {
		return nil, err
	}
	return s.GetToken(t.ID)
}

// DeleteToken removes a token; callers stop being authorized immediately.
func (s *Store) DeleteToken(id int64) error {
	res, err := s.db.Exec(`DELETE FROM tokens WHERE id=?`, id)
	if err != nil {
		return err
	}
	n, _ := res.RowsAffected()
	if n == 0 {
		return ErrNotFound
	}
	return nil
}

// TouchToken updates last_used_at (best effort).
func (s *Store) TouchToken(id int64) {
	if id <= 0 {
		return
	}
	_, _ = s.db.Exec(`UPDATE tokens SET last_used_at=? WHERE id=?`, now(), id)
}

// TokenUsable validates expiry/enabled state; returns a reason when unusable.
func (t *Token) TokenUsable() string {
	if !t.Enabled {
		return "token disabled"
	}
	if t.ExpiresAt != "" {
		if exp, err := time.Parse(time.RFC3339, t.ExpiresAt); err == nil && time.Now().After(exp) {
			return "token expired"
		}
	}
	return ""
}

// UpdateTokenAllowedModels 更新 relay token 的允许模型（模型关联变更时同步）。
func (s *Store) UpdateTokenAllowedModels(id int64, allowedModels StringList) error {
	if id <= 0 {
		return ErrNotFound
	}
	_, err := s.db.Exec(`UPDATE tokens SET allowed_models=? WHERE id=?`, allowedModels, id)
	return err
}
