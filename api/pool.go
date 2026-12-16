package api

import (
	"encoding/json"
	"errors"
	"net/http"
	"strconv"
	"strings"

	"github.com/rlds/model-relay/store"
)

// ---- 模型池 CRUD ----
//
// 默认池由迁移/store 自动保证存在且唯一；管理 API 只做 CRUD 与删除保护：
//   - 默认池不可删除；
//   - 仍被渠道/令牌引用的池不可删除。

func (s *Server) listPools(w http.ResponseWriter, r *http.Request) {
	pools, err := s.st.ListPools()
	if err != nil {
		writeError(w, 500, "openai", err.Error())
		return
	}
	if pools == nil {
		pools = []*store.Pool{}
	}
	writeJSON(w, 200, map[string]any{"pools": pools})
}

func (s *Server) getPool(w http.ResponseWriter, r *http.Request) {
	id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil || id <= 0 {
		writeError(w, 400, "openai", "invalid pool id")
		return
	}
	p, err := s.st.GetPool(id)
	if err != nil {
		writeError(w, 404, "openai", "pool not found")
		return
	}
	writeJSON(w, 200, p)
}

func (s *Server) createPool(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Name        string `json:"name"`
		Description string `json:"description"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeError(w, 400, "openai", "invalid JSON: "+err.Error())
		return
	}
	body.Name = strings.TrimSpace(body.Name)
	if body.Name == "" {
		writeError(w, 400, "openai", "name is required")
		return
	}
	p, err := s.st.CreatePool(body.Name, strings.TrimSpace(body.Description))
	if err != nil {
		if errors.Is(err, store.ErrPoolExists) {
			writeError(w, 409, "openai", err.Error())
			return
		}
		writeError(w, 500, "openai", err.Error())
		return
	}
	writeJSON(w, 201, p)
}

func (s *Server) updatePool(w http.ResponseWriter, r *http.Request) {
	id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil || id <= 0 {
		writeError(w, 400, "openai", "invalid pool id")
		return
	}
	var body struct {
		Name        *string `json:"name"`
		Description *string `json:"description"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeError(w, 400, "openai", "invalid JSON: "+err.Error())
		return
	}
	existing, err := s.st.GetPool(id)
	if err != nil {
		writeError(w, 404, "openai", "pool not found")
		return
	}
	name, desc := existing.Name, existing.Description
	if body.Name != nil {
		name = strings.TrimSpace(*body.Name)
	}
	if body.Description != nil {
		desc = strings.TrimSpace(*body.Description)
	}
	if name == "" {
		writeError(w, 400, "openai", "name is required")
		return
	}
	p, err := s.st.UpdatePool(id, name, desc)
	if err != nil {
		if errors.Is(err, store.ErrPoolExists) {
			writeError(w, 409, "openai", err.Error())
			return
		}
		writeError(w, 500, "openai", err.Error())
		return
	}
	writeJSON(w, 200, p)
}

func (s *Server) deletePool(w http.ResponseWriter, r *http.Request) {
	id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil || id <= 0 {
		writeError(w, 400, "openai", "invalid pool id")
		return
	}
	err = s.st.DeletePool(id)
	switch {
	case errors.Is(err, store.ErrNotFound):
		writeError(w, 404, "openai", "pool not found")
	case errors.Is(err, store.ErrPoolDefault), errors.Is(err, store.ErrPoolInUse):
		writeError(w, 409, "openai", err.Error())
	case err != nil:
		writeError(w, 500, "openai", err.Error())
	default:
		writeJSON(w, 200, map[string]any{"deleted": id})
	}
}

// resolveRequestPool 校验请求显式指定的 pool_id 存在；0/缺省 = 默认池。
// withDefault=true 时把 0 转换为默认池 id（新建渠道/令牌默认归属默认池）。
func (s *Server) resolveRequestPool(poolID int64, withDefault bool) (int64, string) {
	if poolID <= 0 {
		if !withDefault {
			return 0, ""
		}
		p, err := s.st.DefaultPool()
		if err != nil {
			return 0, err.Error()
		}
		return p.ID, ""
	}
	if _, err := s.st.GetPool(poolID); err != nil {
		return 0, "pool not found"
	}
	return poolID, ""
}

// parsePoolQuery 解析可选的 pool_id 查询参数。
func parsePoolQuery(r *http.Request) (int64, bool) {
	v := strings.TrimSpace(r.URL.Query().Get("pool_id"))
	if v == "" {
		return 0, false
	}
	id, err := strconv.ParseInt(v, 10, 64)
	if err != nil || id <= 0 {
		return 0, false
	}
	return id, true
}
