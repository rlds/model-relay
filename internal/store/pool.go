package store

import (
	"database/sql"
	"errors"
	"fmt"
	"strings"
)

// Pool 是模型池：一组渠道 + 令牌的隔离集合。
//
// 默认池（IsDefault=true）始终存在且唯一：历史数据 pool_id=0 与默认池
// 等价；旧请求/旧令牌不传 pool_id 时落到默认池，保持向后兼容。
type Pool struct {
	ID          int64  `json:"id"`
	Name        string `json:"name"`
	Description string `json:"description"`
	IsDefault   bool   `json:"is_default"`
	CreatedAt   string `json:"created_at"`
	UpdatedAt   string `json:"updated_at"`
	// ChannelCount/TokenCount 是管理台展示用的派生字段（不落库）。
	ChannelCount int64 `json:"channel_count"`
	TokenCount   int64 `json:"token_count"`
}

// DefaultPoolName 是自动创建默认池时使用的名称。
const DefaultPoolName = "默认模型池"

var (
	// ErrPoolDefault 拒绝对默认池的删除/降级操作。
	ErrPoolDefault = errors.New("默认池不能删除")
	// ErrPoolInUse 拒绝删除仍被渠道/令牌引用的池。
	ErrPoolInUse = errors.New("池仍被渠道或令牌引用")
	// ErrPoolExists 同名池已存在。
	ErrPoolExists = errors.New("池名称已存在")
)

const poolCols = `id,name,description,is_default,created_at,updated_at`

func scanPool(row interface{ Scan(...any) error }) (*Pool, error) {
	var p Pool
	var isDefault int
	err := row.Scan(&p.ID, &p.Name, &p.Description, &isDefault, &p.CreatedAt, &p.UpdatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	p.IsDefault = isDefault != 0
	return &p, nil
}

// EnsureDefaultPool 幂等地保证默认池存在且唯一。
// 迁移命令会执行同样的 DML；运行期再兜底一次，避免历史库缺行。
func (s *Store) EnsureDefaultPool() (*Pool, error) {
	p, err := s.defaultPoolRow()
	if err == nil {
		s.poolIDCache.Store(p.ID)
		return p, nil
	}
	if !errors.Is(err, ErrNotFound) {
		return nil, err
	}
	// 仅当不存在默认池时插入（SQLite 允许无 FROM 的 SELECT）。
	_, err = s.db.Exec(`INSERT INTO pools(name,description,is_default,created_at,updated_at)
		SELECT ?,?,1,?,? WHERE NOT EXISTS (SELECT 1 FROM pools WHERE is_default=1)`,
		DefaultPoolName, "系统默认池（历史渠道/令牌自动归入）", now(), now())
	if err != nil {
		// 并发竞争可能由唯一键冲突。重读一次，存在即成功。
		if p2, e2 := s.defaultPoolRow(); e2 == nil {
			s.poolIDCache.Store(p2.ID)
			return p2, nil
		}
		return nil, fmt.Errorf("ensure default pool: %w", err)
	}
	p, err = s.defaultPoolRow()
	if err == nil {
		s.poolIDCache.Store(p.ID)
	}
	return p, err
}

func (s *Store) defaultPoolRow() (*Pool, error) {
	p, err := scanPool(s.db.QueryRow(`SELECT ` + poolCols + ` FROM pools WHERE is_default=1 ORDER BY id ASC LIMIT 1`))
	if err != nil {
		return nil, err
	}
	s.fillPoolCounts(p)
	return p, nil
}

// DefaultPool 返回默认池（不存在时自动创建）。
func (s *Store) DefaultPool() (*Pool, error) { return s.EnsureDefaultPool() }

// DefaultPoolID 返回默认池 id；无法确定（表缺失/DB 异常）时返回 0。
// 0 在路由/过滤中表示“兼容历史 pool_id=0 的默认池”语义。
func (s *Store) DefaultPoolID() int64 {
	p, err := s.DefaultPool()
	if err != nil {
		return 0
	}
	return p.ID
}

func (s *Store) fillPoolCounts(p *Pool) {
	if p == nil {
		return
	}
	// 默认池同时统计历史 pool_id=0 的渠道/令牌（旧数据未回填场景）。
	if p.IsDefault {
		_ = s.db.QueryRow(`SELECT
			(SELECT COUNT(*) FROM channels WHERE pool_id=? OR pool_id=0),
			(SELECT COUNT(*) FROM tokens WHERE pool_id=? OR pool_id=0)`, p.ID, p.ID).
			Scan(&p.ChannelCount, &p.TokenCount)
		return
	}
	_ = s.db.QueryRow(`SELECT
		(SELECT COUNT(*) FROM channels WHERE pool_id=?),
		(SELECT COUNT(*) FROM tokens WHERE pool_id=?)`, p.ID, p.ID).
		Scan(&p.ChannelCount, &p.TokenCount)
}

// ListPools 返回全部池（默认池在前）。
func (s *Store) ListPools() ([]*Pool, error) {
	if _, err := s.EnsureDefaultPool(); err != nil {
		return nil, err
	}
	rows, err := s.db.Query(`SELECT ` + poolCols + ` FROM pools ORDER BY is_default DESC, id ASC`)
	if err != nil {
		return nil, err
	}
	var out []*Pool
	for rows.Next() {
		p, err := scanPool(rows)
		if err != nil {
			rows.Close()
			return nil, err
		}
		out = append(out, p)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return nil, err
	}
	rows.Close()
	for _, p := range out {
		s.fillPoolCounts(p)
	}
	return out, nil
}

// GetPool 返回单个池。
func (s *Store) GetPool(id int64) (*Pool, error) {
	if id <= 0 {
		return s.DefaultPool()
	}
	p, err := scanPool(s.db.QueryRow(`SELECT `+poolCols+` FROM pools WHERE id=?`, id))
	if err != nil {
		return nil, err
	}
	s.fillPoolCounts(p)
	return p, nil
}

// FindPoolByName 按名称查找池。
func (s *Store) FindPoolByName(name string) (*Pool, error) {
	return scanPool(s.db.QueryRow(`SELECT `+poolCols+` FROM pools WHERE name=?`, strings.TrimSpace(name)))
}

// CreatePool 新建非默认池。
func (s *Store) CreatePool(name, description string) (*Pool, error) {
	name = strings.TrimSpace(name)
	if name == "" {
		return nil, errors.New("pool name is required")
	}
	if _, err := s.FindPoolByName(name); err == nil {
		return nil, ErrPoolExists
	} else if !errors.Is(err, ErrNotFound) {
		return nil, err
	}
	tnow := now()
	res, err := s.db.Exec(`INSERT INTO pools(name,description,is_default,created_at,updated_at)
		VALUES(?,?,0,?,?)`, name, description, tnow, tnow)
	if err != nil {
		return nil, err
	}
	id, err := res.LastInsertId()
	if err != nil {
		return nil, err
	}
	return s.GetPool(id)
}

// UpdatePool 修改池名称/描述。默认池允许改名，但不能新增默认池或取消默认。
func (s *Store) UpdatePool(id int64, name, description string) (*Pool, error) {
	name = strings.TrimSpace(name)
	if name == "" {
		return nil, errors.New("pool name is required")
	}
	existing, err := s.GetPool(id)
	if err != nil {
		return nil, err
	}
	if other, err := s.FindPoolByName(name); err == nil && other.ID != existing.ID {
		return nil, ErrPoolExists
	} else if err != nil && !errors.Is(err, ErrNotFound) {
		return nil, err
	}
	if _, err := s.db.Exec(`UPDATE pools SET name=?,description=?,updated_at=? WHERE id=?`,
		name, description, now(), existing.ID); err != nil {
		return nil, err
	}
	return s.GetPool(existing.ID)
}

// DeletePool 删除池；默认池与被渠道/令牌引用的池拒绝删除。
func (s *Store) DeletePool(id int64) error {
	p, err := s.GetPool(id)
	if err != nil {
		return err
	}
	if p.IsDefault {
		return ErrPoolDefault
	}
	var channels, tokens int64
	if err := s.db.QueryRow(`SELECT COUNT(*) FROM channels WHERE pool_id=?`, p.ID).Scan(&channels); err != nil {
		return err
	}
	if err := s.db.QueryRow(`SELECT COUNT(*) FROM tokens WHERE pool_id=?`, p.ID).Scan(&tokens); err != nil {
		return err
	}
	if channels > 0 || tokens > 0 {
		return fmt.Errorf("%w（渠道 %d，令牌 %d）", ErrPoolInUse, channels, tokens)
	}
	res, err := s.db.Exec(`DELETE FROM pools WHERE id=? AND is_default=0`, p.ID)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return ErrNotFound
	}
	return nil
}

// resolvePoolID 把 0（未指定/历史默认）归一为默认池 id。
func (s *Store) resolvePoolID(poolID int64) int64 {
	if poolID > 0 {
		return poolID
	}
	return s.DefaultPoolID()
}

// poolFilter 返回按池过滤的 WHERE 子句。默认池同时包含 pool_id=0 的旧数据。
func (s *Store) poolFilter(poolID int64) (string, []any) {
	if poolID <= 0 {
		return "", nil
	}
	def := s.DefaultPoolID()
	if def > 0 && poolID == def {
		return ` WHERE (pool_id=? OR pool_id=0)`, []any{poolID}
	}
	return ` WHERE pool_id=?`, []any{poolID}
}
