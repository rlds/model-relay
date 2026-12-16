package relay

import (
	"context"
	"log/slog"
	"os"
	"testing"

	"github.com/rlds/model-relay/store"
)

type toggleSettings struct{ cfg Settings }

func (t *toggleSettings) RelaySettings(context.Context) (Settings, error) { return t.cfg, nil }

func TestServiceReload_HotEnable(t *testing.T) {
	dsn := os.Getenv("MODEL_RELAY_TEST_DSN")
	if dsn == "" {
		t.Skip("MODEL_RELAY_TEST_DSN not set")
	}
	cfg := DefaultSettings()
	cfg.PublicBaseURL = "https://relay.test"
	cfg.TokenEncryptionKey = "0123456789abcdef0123456789abcdef"
	ts := &toggleSettings{cfg: cfg}
	svc := NewService(Options{
		Settings:  ts,
		OpenStore: func(context.Context) (*store.Store, error) { return store.OpenMySQLExisting(dsn) },
		StateMode: StateShared,
		Logger:    slog.Default(),
	})
	defer svc.Close()
	if err := svc.Init(context.Background()); err != nil {
		t.Fatal(err)
	}
	if svc.Enabled() {
		t.Fatal("startup disabled expected")
	}
	ts.cfg.Enabled = true
	if err := svc.Reload(context.Background()); err != nil {
		t.Fatal(err)
	}
	if !svc.Enabled() {
		t.Fatal("hot enable failed")
	}
	ts.cfg.Enabled = false
	if err := svc.Reload(context.Background()); err != nil {
		t.Fatal(err)
	}
	if svc.Enabled() {
		t.Fatal("disable failed")
	}
}
