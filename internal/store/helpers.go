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
