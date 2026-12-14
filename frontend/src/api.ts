import type {
  DashboardSummary,
  SystemMetrics,
  Task,
  TaskExecution,
  User,
} from './types';

const BASE = '/api';

export class ApiError extends Error {
  status: number;
  retryAfter?: number;

  constructor(message: string, status: number, retryAfter?: number) {
    super(message);
    this.name = 'ApiError';
    this.status = status;
    this.retryAfter = retryAfter;
  }
}

function notifyUnauthorized() {
  window.dispatchEvent(new CustomEvent('taskflow:unauthorized'));
}

async function request<T>(path: string, init?: RequestInit): Promise<T> {
  const response = await fetch(`${BASE}${path}`, {
    ...init,
    credentials: 'same-origin',
    headers: {
      Accept: 'application/json',
      ...(init?.headers ?? {}),
    },
  });

  if (!response.ok) {
    const text = await response.text();
    let message = text || `Request failed with ${response.status}`;
    let retryAfter: number | undefined;

    try {
      const payload = JSON.parse(text) as { error?: string; retry_after?: number };
      if (typeof payload.error === 'string' && payload.error) {
        message = payload.error;
      }
      if (typeof payload.retry_after === 'number') {
        retryAfter = payload.retry_after;
      }
    } catch {
      // Plain-text errors keep the raw body.
    }

    if (retryAfter === undefined) {
      const header = response.headers.get('Retry-After');
      if (header) {
        const parsed = Number(header);
        if (!Number.isNaN(parsed)) retryAfter = parsed;
      }
    }

    if (response.status === 401 && path !== '/auth/login') {
      notifyUnauthorized();
    }

    throw new ApiError(message, response.status, retryAfter);
  }

  const contentType = response.headers.get('content-type') ?? '';
  if (!contentType.includes('application/json')) {
    return (await response.text()) as T;
  }
  return (await response.json()) as T;
}

export function getMe(signal?: AbortSignal): Promise<User> {
  return request<User>('/auth/me', { signal });
}

export function login(email: string, password: string): Promise<User> {
  return request<User>('/auth/login', {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ email, password }),
  });
}

export function register(email: string, password: string): Promise<User> {
  return request<User>('/auth/register', {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ email, password }),
  });
}

export function logout(): Promise<string> {
  return request<string>('/auth/logout', { method: 'POST' });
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
    credentials: 'same-origin',
    headers: { Accept: 'text/markdown' },
  });
  if (!response.ok) {
    if (response.status === 401) notifyUnauthorized();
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
