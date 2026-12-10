import type {
  DashboardSummary,
  SystemMetrics,
  Task,
  TaskExecution,
} from './types';

const BASE = '/api';

export class ApiError extends Error {
  status: number;

  constructor(message: string, status: number) {
    super(message);
    this.name = 'ApiError';
    this.status = status;
  }
}

async function request<T>(path: string, init?: RequestInit): Promise<T> {
  const response = await fetch(`${BASE}${path}`, {
    ...init,
    headers: {
      Accept: 'application/json',
      ...(init?.headers ?? {}),
    },
  });

  if (!response.ok) {
    const text = await response.text();
    throw new ApiError(text || `Request failed with ${response.status}`, response.status);
  }

  const contentType = response.headers.get('content-type') ?? '';
  if (!contentType.includes('application/json')) {
    return (await response.text()) as T;
  }
  return (await response.json()) as T;
}

export function listTasks(signal?: AbortSignal): Promise<Task[]> {
  return request<Task[]>('/tasks', { signal });
}

export function getTask(id: number, signal?: AbortSignal): Promise<Task> {
  return request<Task>(`/tasks/${id}`, { signal });
}

export function getTaskExecution(id: number, signal?: AbortSignal): Promise<TaskExecution> {
  return request<TaskExecution>(`/tasks/${id}/execution`, { signal });
}

export function getDashboardSummary(signal?: AbortSignal): Promise<DashboardSummary> {
  return request<DashboardSummary>('/system/summary', { signal });
}

export function getSystemMetrics(signal?: AbortSignal): Promise<SystemMetrics> {
  return request<SystemMetrics>('/system/metrics', { signal });
}

export async function getReport(id: number, signal?: AbortSignal): Promise<string> {
  const response = await fetch(`${BASE}/tasks/${id}/report`, {
    signal,
    headers: { Accept: 'text/markdown' },
  });
  if (!response.ok) {
    const text = await response.text();
    throw new ApiError(text || `Report request failed with ${response.status}`, response.status);
  }
  return response.text();
}

export function reportUrl(id: number): string {
  return `${BASE}/tasks/${id}/report`;
}

export interface CreateTaskResponse {
  id: number;
  name: string;
  description: string;
  status: string;
}

export function createResearchTask(
  query: string,
  reportType: string,
): Promise<CreateTaskResponse> {
  const idempotencyKey = `web-${crypto.randomUUID()}`;
  return request<CreateTaskResponse>('/tasks', {
    method: 'POST',
    headers: {
      'Content-Type': 'application/json',
      'Idempotency-Key': idempotencyKey,
    },
    body: JSON.stringify({
      name: 'deep-research',
      description: JSON.stringify({
        query,
        report_type: reportType,
      }),
    }),
  });
}
