package api

import (
	"testing"

	"github.com/rlds/model-relay/store"
)

func TestConfiguredChannelModels(t *testing.T) {
	ch := &store.Channel{
		ModelName: "deepseek-v4-flash",
		Models:    store.StringList{"deepseek-v4-pro", "deepseek-v4-flash", ""},
	}
	models := configuredChannelModels(ch)
	if len(models) != 2 {
		t.Fatalf("models=%v, want 2", models)
	}
	if models[0] != "deepseek-v4-flash" || models[1] != "deepseek-v4-pro" {
		t.Fatalf("unexpected models: %v", models)
	}
}
