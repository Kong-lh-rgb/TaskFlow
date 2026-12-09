package config

import (
	"strings"
	"testing"
	"time"
)

func setBaseEnv(t *testing.T) {
	t.Helper()

	t.Setenv("TASKFLOW_DSN",
		"user:pass@tcp(127.0.0.1:3306)/taskflow")
	t.Setenv("TASKFLOW_WORKER_IDLE_MIN", "")
	t.Setenv("TASKFLOW_WORKER_IDLE_MAX", "")
	t.Setenv("TASKFLOW_WORKER_ERROR_MIN", "")
	t.Setenv("TASKFLOW_WORKER_ERROR_MAX", "")

	t.Setenv("TASKFLOW_RESEARCH_PYTHON", "")
	t.Setenv("TASKFLOW_RESEARCH_RUNNER", "")
	t.Setenv("TASKFLOW_RESEARCH_WORKDIR", "")
	t.Setenv("TASKFLOW_RESEARCH_REPORTS_DIR", "")
	t.Setenv("TASKFLOW_RESEARCH_TIMEOUT", "")
	t.Setenv("TASKFLOW_RESEARCH_GRACE", "")

	t.Setenv("TASKFLOW_REMOTE_RESEARCH", "")
	t.Setenv("TASKFLOW_RESEARCH_NODE_ADDR", "")
	t.Setenv("TASKFLOW_RESEARCH_NODE_ID", "")
	t.Setenv("TASKFLOW_REMOTE_REPORTS_DIR", "")
	t.Setenv("TASKFLOW_REMOTE_RPC_TIMEOUT", "")
	t.Setenv("TASKFLOW_REMOTE_POLL_INTERVAL", "")
	t.Setenv("TASKFLOW_REMOTE_JOB_TIMEOUT", "")
	t.Setenv("TASKFLOW_REMOTE_CANCEL_TIMEOUT", "")
}

func TestLoadWorkerPollDefaults(t *testing.T) {
	setBaseEnv(t)

	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load: %v", err)
	}

	if cfg.WorkerIdleMin != 100*time.Millisecond ||
		cfg.WorkerIdleMax != time.Second ||
		cfg.WorkerErrorMin != 200*time.Millisecond ||
		cfg.WorkerErrorMax != 5*time.Second {
		t.Fatalf("unexpected defaults: %+v", cfg)
	}
}

func TestLoadWorkerPollOverrides(t *testing.T) {
	setBaseEnv(t)
	t.Setenv("TASKFLOW_WORKER_IDLE_MIN", "50ms")
	t.Setenv("TASKFLOW_WORKER_IDLE_MAX", "500ms")
	t.Setenv("TASKFLOW_WORKER_ERROR_MIN", "1s")
	t.Setenv("TASKFLOW_WORKER_ERROR_MAX", "10s")

	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load: %v", err)
	}

	if cfg.WorkerIdleMin != 50*time.Millisecond ||
		cfg.WorkerIdleMax != 500*time.Millisecond ||
		cfg.WorkerErrorMin != time.Second ||
		cfg.WorkerErrorMax != 10*time.Second {
		t.Fatalf("unexpected overrides: %+v", cfg)
	}
}

func TestLoadRejectsInvalidWorkerPoll(t *testing.T) {
	cases := []struct {
		name string
		key  string
		val  string
	}{
		{"invalid duration", "TASKFLOW_WORKER_IDLE_MIN", "not-a-duration"},
		{"zero duration", "TASKFLOW_WORKER_ERROR_MAX", "0s"},
		{"negative duration", "TASKFLOW_WORKER_IDLE_MAX", "-1s"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			setBaseEnv(t)
			t.Setenv(tc.key, tc.val)

			_, err := Load()
			if err == nil {
				t.Fatal("expected error")
			}
			if !strings.Contains(err.Error(), tc.key) {
				t.Fatalf("error %q does not mention %s", err, tc.key)
			}
		})
	}
}

func TestLoadRejectsMaxBelowMin(t *testing.T) {
	setBaseEnv(t)
	t.Setenv("TASKFLOW_WORKER_IDLE_MIN", "2s")
	t.Setenv("TASKFLOW_WORKER_IDLE_MAX", "1s")

	_, err := Load()
	if err == nil {
		t.Fatal("expected error")
	}
	if !strings.Contains(err.Error(), "TASKFLOW_WORKER_IDLE_MAX") {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestLoadDeepResearchDisabledByDefault(t *testing.T) {
	setBaseEnv(t)

	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.ResearchPython != "" || cfg.ResearchRunner != "" ||
		cfg.ResearchWorkdir != "" || cfg.ResearchReportsDir != "" {
		t.Fatalf("research paths should be empty: %+v", cfg)
	}
	if cfg.ResearchTimeout != 10*time.Minute ||
		cfg.ResearchGrace != 5*time.Second {
		t.Fatalf("unexpected research durations: %+v", cfg)
	}
}

func TestLoadDeepResearchRequiresAllPaths(t *testing.T) {
	setBaseEnv(t)
	t.Setenv("TASKFLOW_RESEARCH_PYTHON", "/usr/bin/python3")

	_, err := Load()
	if err == nil {
		t.Fatal("expected error for partial research config")
	}
	if !strings.Contains(err.Error(), "TASKFLOW_RESEARCH_RUNNER") {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestLoadDeepResearchConfig(t *testing.T) {
	setBaseEnv(t)
	t.Setenv("TASKFLOW_RESEARCH_PYTHON", "/usr/bin/python3")
	t.Setenv("TASKFLOW_RESEARCH_RUNNER", "/tmp/runner.py")
	t.Setenv("TASKFLOW_RESEARCH_WORKDIR", "/tmp/repo")
	t.Setenv("TASKFLOW_RESEARCH_REPORTS_DIR", "/tmp/reports")
	t.Setenv("TASKFLOW_RESEARCH_TIMEOUT", "2m")
	t.Setenv("TASKFLOW_RESEARCH_GRACE", "3s")

	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.ResearchPython != "/usr/bin/python3" ||
		cfg.ResearchRunner != "/tmp/runner.py" ||
		cfg.ResearchWorkdir != "/tmp/repo" ||
		cfg.ResearchReportsDir != "/tmp/reports" ||
		cfg.ResearchTimeout != 2*time.Minute ||
		cfg.ResearchGrace != 3*time.Second {
		t.Fatalf("unexpected config: %+v", cfg)
	}
}

func TestLoadRemoteResearchDisabledByDefault(t *testing.T) {
	setBaseEnv(t)

	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.RemoteResearch {
		t.Fatal("remote research should be disabled by default")
	}
	if cfg.RemoteJobTimeout != 10*time.Minute ||
		cfg.RemotePollInterval != 2*time.Second ||
		cfg.RemoteRPCTimeout != 10*time.Second ||
		cfg.RemoteCancelTimeout != 5*time.Second {
		t.Fatalf("unexpected remote defaults: %+v", cfg)
	}
}

func TestLoadRemoteResearchRequiresBinding(t *testing.T) {
	setBaseEnv(t)
	t.Setenv("TASKFLOW_REMOTE_RESEARCH", "1")
	t.Setenv("TASKFLOW_RESEARCH_NODE_ADDR", "node:50051")

	_, err := Load()
	if err == nil {
		t.Fatal("expected error for missing node id/reports dir")
	}
	if !strings.Contains(err.Error(), "TASKFLOW_RESEARCH_NODE_ID") {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestLoadRemoteResearchConfig(t *testing.T) {
	setBaseEnv(t)
	t.Setenv("TASKFLOW_REMOTE_RESEARCH", "true")
	t.Setenv("TASKFLOW_RESEARCH_NODE_ADDR", "research-node:50051")
	t.Setenv("TASKFLOW_RESEARCH_NODE_ID", "node-1")
	t.Setenv("TASKFLOW_REMOTE_REPORTS_DIR", "/reports")
	t.Setenv("TASKFLOW_REMOTE_RPC_TIMEOUT", "3s")
	t.Setenv("TASKFLOW_REMOTE_POLL_INTERVAL", "500ms")
	t.Setenv("TASKFLOW_REMOTE_JOB_TIMEOUT", "4m")
	t.Setenv("TASKFLOW_REMOTE_CANCEL_TIMEOUT", "2s")

	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if !cfg.RemoteResearch ||
		cfg.ResearchNodeAddr != "research-node:50051" ||
		cfg.ResearchNodeID != "node-1" ||
		cfg.RemoteReportsDir != "/reports" ||
		cfg.RemoteRPCTimeout != 3*time.Second ||
		cfg.RemotePollInterval != 500*time.Millisecond ||
		cfg.RemoteJobTimeout != 4*time.Minute ||
		cfg.RemoteCancelTimeout != 2*time.Second {
		t.Fatalf("unexpected remote config: %+v", cfg)
	}
}
