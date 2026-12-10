import type { ResearchArtifact, ResearchInput, Task } from './types';

export function parseResearchInput(description: string): ResearchInput | null {
  try {
    const parsed = JSON.parse(description) as Partial<ResearchInput>;
    if (typeof parsed.query !== 'string') return null;
    return {
      query: parsed.query,
      report_type: parsed.report_type ?? 'research_report',
    };
  } catch {
    return null;
  }
}

export function parseArtifact(result: string | null): ResearchArtifact | null {
  if (!result) return null;
  try {
    const parsed = JSON.parse(result) as ResearchArtifact;
    if (typeof parsed !== 'object' || parsed === null) return null;
    if (!parsed.report_path && !parsed.duration_ms && !parsed.execution_id) return null;
    return parsed;
  } catch {
    return null;
  }
}

export function taskTitle(task: Pick<Task, 'description' | 'name'>): string {
  return parseResearchInput(task.description)?.query ?? task.name;
}

export function statusLabel(status: string): string {
  switch (status) {
    case 'pending':
    case 'queued':
    case 'submitting':
      return 'Queued';
    case 'running':
      return 'Running';
    case 'completed':
      return 'Completed';
    case 'failed':
      return 'Failed';
    case 'canceled':
      return 'Canceled';
    default:
      return status ? status[0].toUpperCase() + status.slice(1) : 'Unknown';
  }
}

export function statusTone(status: string): 'active' | 'success' | 'danger' | 'idle' {
  if (status === 'running') return 'active';
  if (status === 'completed') return 'success';
  if (status === 'failed' || status === 'canceled') return 'danger';
  return 'idle';
}

export function formatAge(value: string, now = Date.now()): string {
  const timestamp = Date.parse(value);
  if (Number.isNaN(timestamp)) return '—';
  const seconds = Math.max(0, Math.round((now - timestamp) / 1000));
  if (seconds < 5) return 'just now';
  if (seconds < 60) return `${seconds}s ago`;
  const minutes = Math.floor(seconds / 60);
  if (minutes < 60) return `${minutes}m ago`;
  const hours = Math.floor(minutes / 60);
  if (hours < 24) return `${hours}h ago`;
  return `${Math.floor(hours / 24)}d ago`;
}

export function formatClock(value: string): string {
  const date = new Date(value);
  if (Number.isNaN(date.getTime())) return '—';
  return new Intl.DateTimeFormat('en-US', {
    month: 'short',
    day: 'numeric',
    hour: '2-digit',
    minute: '2-digit',
  }).format(date);
}

export function formatDuration(ms?: number | null): string {
  if (ms === undefined || ms === null || Number.isNaN(ms)) return '—';
  if (ms < 1000) return `${Math.round(ms)} ms`;
  const seconds = ms / 1000;
  if (seconds < 60) return `${seconds.toFixed(seconds < 10 ? 1 : 0)} s`;
  const minutes = Math.floor(seconds / 60);
  const rest = Math.round(seconds % 60);
  return `${minutes}m ${rest}s`;
}

export function formatBytes(bytes?: number | null): string {
  if (bytes === undefined || bytes === null || Number.isNaN(bytes)) return '—';
  if (bytes < 1024) return `${bytes} B`;
  if (bytes < 1024 * 1024) return `${(bytes / 1024).toFixed(1)} KB`;
  return `${(bytes / (1024 * 1024)).toFixed(1)} MB`;
}

export function shortId(value: string, head = 8, tail = 4): string {
  if (value.length <= head + tail + 1) return value;
  return `${value.slice(0, head)}…${value.slice(-tail)}`;
}

export function plural(count: number, singular: string, pluralForm?: string): string {
  return count === 1 ? singular : pluralForm ?? `${singular}s`;
}
