package main

import "testing"

func TestParseRole(t *testing.T) {
	tests := []struct {
		name    string
		input   string
		want    role
		wantErr bool
	}{
		{name: "all", input: "all", want: roleAll},
		{name: "api", input: "api", want: roleAPI},
		{name: "worker", input: "worker", want: roleWorker},
		{name: "scheduler", input: "scheduler", want: roleScheduler},
		{name: "empty", input: "", wantErr: true},
		{name: "unknown", input: "gateway", wantErr: true},
		{name: "case sensitive", input: "API", wantErr: true},
		{name: "with spaces", input: " worker", wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := parseRole(tt.input)

			if tt.wantErr {
				if err == nil {
					t.Fatalf(
						"parseRole(%q) 期望错误，实际得到 %q",
						tt.input, got,
					)
				}
				return
			}

			if err != nil {
				t.Fatalf("parseRole(%q) 返回错误: %v", tt.input, err)
			}
			if got != tt.want {
				t.Fatalf(
					"parseRole(%q) = %q, want %q",
					tt.input, got, tt.want,
				)
			}
		})
	}
}

// 角色能力矩阵：确保 worker/scheduler 不会监听 HTTP，
// 且每个角色只启动自己需要的组件。
func TestRoleComponents(t *testing.T) {
	tests := []struct {
		role      role
		http      bool
		outbox    bool
		workers   bool
		consumers bool
		recovery  bool
	}{
		{
			role: roleAll, http: true, outbox: true,
			workers: true, consumers: true, recovery: true,
		},
		{
			role: roleAPI, http: true, outbox: true,
		},
		{
			role: roleWorker, workers: true, consumers: true,
		},
		{
			role: roleScheduler, recovery: true,
		},
	}

	for _, tt := range tests {
		t.Run(string(tt.role), func(t *testing.T) {
			checks := []struct {
				name string
				got  bool
				want bool
			}{
				{"http", tt.role.startsHTTP(), tt.http},
				{"outbox", tt.role.startsOutbox(), tt.outbox},
				{
					"polling workers",
					tt.role.startsPollingWorkers(),
					tt.workers,
				},
				{
					"consumers",
					tt.role.startsConsumers(),
					tt.consumers,
				},
				{"recovery", tt.role.startsRecovery(), tt.recovery},
			}

			for _, c := range checks {
				if c.got != c.want {
					t.Errorf(
						"role=%s %s = %t, want %t",
						tt.role, c.name, c.got, c.want,
					)
				}
			}
		})
	}
}

func TestResolveInstanceID(t *testing.T) {
	t.Setenv("TASKFLOW_INSTANCE_ID", "worker-test-1")

	if got := resolveInstanceID(); got != "worker-test-1" {
		t.Fatalf(
			"期望使用 TASKFLOW_INSTANCE_ID，实际 %q", got,
		)
	}
}
