export interface User {
  id: number;
  email: string;
  created_at: string;
}

export type TaskStatus = 'pending' | 'running' | 'completed' | 'failed';

export interface Task {
  id: number;
  name: string;
  description: string;
  status: TaskStatus | string;
  attempt: number;
  max_attempts: number;
  result: string | null;
  created_at: string;
  lease_owner?: string | null;
}

export interface RemoteExecution {
  execution_id: string;
  task_id: number;
  node_id: string;
  query_hash: string;
  report_type: string;
  status: string;
  report_path?: string;
  report_sha256?: string;
  report_bytes?: number;
  error?: string;
  created_at: string;
  updated_at: string;
}

export interface TaskExecution {
  task_id: number;
  name: string;
  status: string;
  attempt: number;
  max_attempts: number;
  lease_owner?: string | null;
  created_at: string;
  remote_execution?: RemoteExecution;
}

export interface NodeSummary {
  node_id: string;
  total: number;
  running: number;
  completed: number;
  failed: number;
}

export interface DashboardSummary {
  tasks: Record<string, number>;
  task_types: Record<string, number>;
  remote_statuses: Record<string, number>;
  nodes: NodeSummary[];
  running_lease_owners: number;
  generated_at: string;
}

export interface SystemMetrics {
  available: boolean;
  targets_up: number;
  active_tasks: number;
  completed_1h: number;
  failed_1h: number;
  retries_1h: number;
  recovery_1h: number;
  http_rps: number;
  checked_at: string;
  error?: string;
}

export interface ResearchInput {
  query: string;
  report_type: string;
}

export interface ResearchArtifact {
  status?: string;
  execution_id?: string;
  node_id?: string;
  report_path?: string;
  report_type?: string;
  bytes?: number;
  sha256?: string;
  duration_ms?: number;
  source_count?: number;
}
