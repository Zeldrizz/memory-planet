package main

import (
	"log/slog"
	"path/filepath"
	"testing"

	"memoryplanet/platform/identitytls"
)

func TestLocalModeRequiresExplicitLoopbackDevelopment(t *testing.T) {
	t.Setenv("MP_JOURNAL_DIR", filepath.Join(t.TempDir(), "journal"))
	t.Setenv("MP_JOURNAL_REPLICAS_FILE", "")
	t.Setenv("MP_JOURNAL_WITNESS_FILE", "")
	t.Setenv("MP_LISTEN", "127.0.0.1:8080")
	t.Setenv("MP_ENVIRONMENT", "development")
	logger := slog.New(slog.DiscardHandler)
	for _, mode := range []string{"", "typo", "coordinator"} {
		t.Setenv("MP_JOURNAL_MODE", mode)
		if store, err := openJournal(t.Context(), logger, identitytls.Files{}); err == nil {
			store.close()
			t.Fatal("ambiguous journal mode accepted")
		}
	}
	t.Setenv("MP_JOURNAL_MODE", "standalone")
	t.Setenv("MP_LISTEN", "0.0.0.0:8080")
	if store, err := openJournal(t.Context(), logger, identitytls.Files{}); err == nil {
		store.close()
		t.Fatal("standalone mode accepted a non-loopback listener")
	}
	t.Setenv("MP_LISTEN", "127.0.0.1:8080")
	t.Setenv("MP_ENVIRONMENT", "production")
	if store, err := openJournal(t.Context(), logger, identitytls.Files{}); err == nil {
		store.close()
		t.Fatal("production enabled single-copy acknowledgements")
	}
	t.Setenv("MP_ENVIRONMENT", "development")
	store, err := openJournal(t.Context(), logger, identitytls.Files{})
	if err != nil {
		t.Fatal(err)
	}
	defer store.close()
	if err := store.ready(t.Context()); err != nil {
		t.Fatal(err)
	}
}
