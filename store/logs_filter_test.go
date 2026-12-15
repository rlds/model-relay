package store

import (
	"strings"
	"testing"
)

func TestRequestLogFilterAgentNickname(t *testing.T) {
	where, args := requestLogFilter(RequestLogFilter{AgentNickname: "weichat", Status: "success"})
	if !strings.Contains(where, "agent_nickname=?") {
		t.Fatalf("where 缺少 agent_nickname 条件: %s", where)
	}
	if !strings.Contains(where, "status=?") {
		t.Fatalf("where 缺少 status 条件: %s", where)
	}
	if len(args) != 2 || args[0] != "success" || args[1] != "weichat" {
		t.Fatalf("筛选参数顺序错误: %#v", args)
	}
}

func TestRequestLogFilterEmptyAgentNickname(t *testing.T) {
	where, _ := requestLogFilter(RequestLogFilter{})
	if strings.Contains(where, "agent_nickname") {
		t.Fatalf("空 Agent 昵称不应产生筛选条件: %s", where)
	}
}
