package main

import (
	"net/http"
	"net/url"
	"strings"
	"testing"

	"github.com/cardano-community/koios-artifacts/pool-meta-fetcher/internal/config"
)

func TestDefaultConfigPath(t *testing.T) {
	t.Setenv("CNODE_HOME", "/opt/cardano/cnode")
	if got := defaultConfigPath(); got != "/opt/cardano/cnode/priv/pool-meta-fetcher.yaml" {
		t.Errorf("defaultConfigPath() = %q", got)
	}
	t.Setenv("CNODE_HOME", "")
	if got := defaultConfigPath(); got != "/etc/koios/pool-meta-fetcher.yaml" {
		t.Errorf("defaultConfigPath() without CNODE_HOME = %q", got)
	}
}

func TestNeedsRuntimeRebuild(t *testing.T) {
	old := &config.Config{}
	newCfg := &config.Config{}
	if needsRuntimeRebuild(old, newCfg) {
		t.Error("identical configs should not need rebuild")
	}

	newCfg.Fetch.Poll.PollIntervalSeconds = 600
	if needsRuntimeRebuild(old, newCfg) {
		t.Error("poll interval change should not need runtime rebuild")
	}

	newCfg = &config.Config{}
	newCfg.Fetch.HTTP.UserAgent = "changed"
	if !needsRuntimeRebuild(old, newCfg) {
		t.Error("http change should need runtime rebuild")
	}

	newCfg = &config.Config{}
	newCfg.Fetch.Validation.MaxBodyBytes = 1024
	if !needsRuntimeRebuild(old, newCfg) {
		t.Error("validation change should need runtime rebuild")
	}

	newCfg = &config.Config{}
	newCfg.Fetch.PrivateIPPolicy = "allow_all"
	if !needsRuntimeRebuild(old, newCfg) {
		t.Error("private IP policy change should need runtime rebuild")
	}
}

func TestApplyReloadReportsChangedAndSkipped(t *testing.T) {
	old := &config.Config{}
	old.Fetch.Enabled = true
	newCfg := &config.Config{}
	newCfg.Fetch.Enabled = true
	newCfg.Fetch.Poll.PollIntervalSeconds = 600
	newCfg.DatabaseURL = "postgres://new"

	r := applyReload(old, newCfg, nil)
	if len(r.Changed) == 0 {
		t.Error("expected changed poll interval to be reported")
	}
	foundSkipped := false
	for _, s := range r.Skipped {
		if s == "database_url" {
			foundSkipped = true
		}
	}
	if !foundSkipped {
		t.Errorf("expected database_url in skipped, got %v", r.Skipped)
	}
}

func TestRedirectPolicyMax(t *testing.T) {
	cfg := &config.Config{}
	cfg.Fetch.HTTP.MaxRedirects = 1
	cfg.Fetch.Validation.FollowCrossHostRedirects = true
	check := buildRedirectPolicy(cfg)
	req := &http.Request{URL: &url.URL{Scheme: "https", Host: "example.com"}}
	if err := check(req, []*http.Request{{URL: &url.URL{Scheme: "https", Host: "example.com"}}}); err != nil {
		t.Errorf("first redirect should be allowed: %v", err)
	}
	err := check(req, []*http.Request{
		{URL: &url.URL{Scheme: "https", Host: "example.com"}},
		{URL: &url.URL{Scheme: "https", Host: "example.com"}},
	})
	if err == nil || !strings.Contains(err.Error(), "stopped after 1 redirects") {
		t.Errorf("second redirect should be rejected, got %v", err)
	}
}
