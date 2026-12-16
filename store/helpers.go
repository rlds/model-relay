package store

import (
	"encoding/json"
	"fmt"
	"strings"
)

func jsonMarshal(v any) ([]byte, error) { return json.Marshal(v) }

func jsonUnmarshalStringList(s string, out *StringList) error {
	s = strings.TrimSpace(s)
	if s == "" {
		*out = nil
		return nil
	}
	var list []string
	if err := json.Unmarshal([]byte(s), &list); err != nil {
		return fmt.Errorf("parse string list %q: %w", s, err)
	}
	*out = list
	return nil
}

// avgIntSQL 生成方言无关的“平均值取整”CAST 表达式。
//
// SQLite 的类型名 SIGNED 不具备 INTEGER 亲和性（连 "INT" 都不包含），
// CAST(AVG(x) AS SIGNED) 仍返回 float64，扫描到 int64 会报
// “converting driver.Value type float64 ... to a int64”；必须用 INTEGER。
// MySQL 不支持独立的 INTEGER 类型名，沿用 SIGNED。
func (s *Store) avgIntSQL(expr string) string {
	if s.db.mysql {
		return "CAST(" + expr + " AS SIGNED)"
	}
	return "CAST(" + expr + " AS INTEGER)"
}
