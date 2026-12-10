import {
  ArrowLeft,
  ArrowUpRight,
  Download,
  FileText,
  Loader2,
  RefreshCw,
} from 'lucide-react';
import { useEffect, useRef, useState, type ReactNode } from 'react';
import { Link, useParams } from 'react-router-dom';
import ReactMarkdown from 'react-markdown';
import remarkGfm from 'remark-gfm';
import {
  ApiError,
  getReport,
  getTask,
  getTaskExecution,
  reportUrl,
} from '../api';
import { CopyButton } from '../components/CopyButton';
import { Status } from '../components/Status';
import type { Task, TaskExecution } from '../types';
import {
  formatBytes,
  formatClock,
  formatDuration,
  parseArtifact,
  parseResearchInput,
  shortId,
  statusLabel,
} from '../utils';

function MetaRow({
  label,
  children,
  mono = false,
}: {
  label: string;
  children: ReactNode;
  mono?: boolean;
}) {
  return (
    <div className="meta-row">
      <dt>{label}</dt>
      <dd className={mono ? 'mono' : undefined}>{children}</dd>
    </div>
  );
}

function ExecutionWire({
  task,
  execution,
  artifact,
}: {
  task: Task;
  execution: TaskExecution | null;
  artifact: ReturnType<typeof parseArtifact>;
}) {
  const remote = execution?.remote_execution;
  const points = [
    {
      label: 'Task created',
      time: task.created_at,
      detail: `#${task.id}`,
      tone: 'idle',
    },
  ];

  if (remote) {
    points.push({
      label: 'Execution bound',
      time: remote.created_at,
      detail: shortId(remote.execution_id, 10, 5),
      tone: 'idle',
    });
    points.push({
      label: `Remote ${statusLabel(remote.status).toLowerCase()}`,
      time: remote.updated_at,
      detail: remote.node_id,
      tone:
        remote.status === 'completed'
          ? 'success'
          : remote.status === 'failed'
            ? 'danger'
            : 'active',
    });
  }

  if (artifact?.duration_ms) {
    points.push({
      label: 'Report written',
      time: remote?.updated_at ?? task.created_at,
      detail: artifact.source_count
        ? `${formatBytes(artifact.bytes)} · ${artifact.source_count} sources`
        : formatBytes(artifact.bytes),
      tone: 'success',
    });
  }

  return (
    <div className="wire" aria-label="Execution timeline">
      {points.map((point, index) => (
        <div className={`wire__point wire__point--${point.tone}`} key={`${point.label}-${index}`}>
          <span className="wire__dot" aria-hidden="true" />
          <div className="wire__body">
            <div className="wire__top">
              <strong>{point.label}</strong>
              <time className="mono">{formatClock(point.time)}</time>
            </div>
            <span className="wire__detail">{point.detail}</span>
          </div>
        </div>
      ))}
    </div>
  );
}

export function TaskDetail() {
  const params = useParams();
  const taskId = Number(params.id);
  const [task, setTask] = useState<Task | null>(null);
  const [execution, setExecution] = useState<TaskExecution | null>(null);
  const [report, setReport] = useState('');
  const [reportError, setReportError] = useState('');
  const [loadError, setLoadError] = useState('');
  const [reportLoading, setReportLoading] = useState(false);
  const [refreshing, setRefreshing] = useState(false);
  const reportRequested = useRef<string | null>(null);

  useEffect(() => {
    if (!Number.isFinite(taskId) || taskId <= 0) {
      setLoadError('Invalid task ID.');
      return;
    }

    let cancelled = false;
    const controller = new AbortController();

    async function load() {
      try {
        const [nextTask, nextExecution] = await Promise.all([
          getTask(taskId, controller.signal),
          getTaskExecution(taskId, controller.signal).catch((cause) => {
            if (cause instanceof ApiError && cause.status === 404) return null;
            throw cause;
          }),
        ]);
        if (cancelled) return;
        setTask(nextTask);
        setExecution(nextExecution);
        setLoadError('');
      } catch (cause) {
        if (cancelled || (cause instanceof DOMException && cause.name === 'AbortError')) return;
        setLoadError(
          cause instanceof ApiError && cause.status === 404
            ? 'This task does not exist.'
            : 'Could not load this run. The API may be offline.',
        );
      }
    }

    load();
    const timer = window.setInterval(load, 2500);
    return () => {
      cancelled = true;
      controller.abort();
      window.clearInterval(timer);
    };
  }, [taskId]);

  useEffect(() => {
    if (!task || task.status !== 'completed') return;

    const requestKey = `${task.id}:${task.status}`;
    if (reportRequested.current === requestKey) return;
    reportRequested.current = requestKey;

    let cancelled = false;
    const controller = new AbortController();
    setReportLoading(true);
    setReportError('');
    getReport(task.id, controller.signal)
      .then((value) => {
        if (!cancelled) setReport(value);
      })
      .catch((cause) => {
        if (cancelled) return;
        setReportError(
          cause instanceof ApiError && cause.status === 404
            ? 'No report file is recorded for this run.'
            : cause instanceof ApiError && cause.status === 503
              ? 'Report storage is not mounted on this API instance.'
              : 'The report could not be loaded.',
        );
      })
      .finally(() => {
        if (!cancelled) setReportLoading(false);
      });
    return () => {
      cancelled = true;
      controller.abort();
    };
  }, [task?.id, task?.status]);

  async function refresh() {
    if (!task) return;
    setRefreshing(true);
    try {
      const [nextTask, nextExecution] = await Promise.all([
        getTask(task.id),
        getTaskExecution(task.id).catch(() => null),
      ]);
      setTask(nextTask);
      setExecution(nextExecution);
      setLoadError('');
    } finally {
      setRefreshing(false);
    }
  }

  if (loadError && !task) {
    return (
      <div className="page">
        <Link to="/" className="back-link">
          <ArrowLeft size={14} /> All runs
        </Link>
        <div className="notice notice--danger">{loadError}</div>
      </div>
    );
  }

  if (!task) {
    return (
      <div className="page detail-loading">
        <Loader2 size={18} className="spin" />
        Loading run…
      </div>
    );
  }

  const input = parseResearchInput(task.description);
  const artifact = parseArtifact(task.result);
  const remote = execution?.remote_execution;
  const title = input?.query ?? task.name;
  const worker = execution?.lease_owner ?? task.lease_owner;
  const executionId = remote?.execution_id ?? artifact?.execution_id;
  const nodeId = remote?.node_id ?? artifact?.node_id;
  const duration = artifact?.duration_ms;

  return (
    <div className="page page--detail">
      <Link to="/" className="back-link">
        <ArrowLeft size={14} /> All runs
      </Link>

      <header className="detail-head">
        <div className="detail-head__main">
          <div className="detail-head__eyebrow">
            <Status status={task.status} />
            <span className="type-label">
              {task.name === 'deep-research' ? 'Deep research' : task.name}
            </span>
            <span className="mono muted">Task #{task.id}</span>
          </div>
          <h1>{title}</h1>
          <p className="detail-head__meta">
            Attempt <span className="mono">{task.attempt}/{task.max_attempts}</span>
            <span className="dot-sep">·</span>
            created {formatClock(task.created_at)}
            {duration ? (
              <>
                <span className="dot-sep">·</span>
                {formatDuration(duration)} execution
              </>
            ) : null}
          </p>
        </div>
        <div className="detail-head__actions">
          <button
            type="button"
            className="icon-button"
            onClick={refresh}
            aria-label="Refresh run"
            title="Refresh"
            disabled={refreshing}
          >
            <RefreshCw size={15} className={refreshing ? 'spin' : ''} />
          </button>
          {report && (
            <a className="button button--quiet" href={reportUrl(task.id)} download>
              <Download size={14} />
              Download report
            </a>
          )}
        </div>
      </header>

      {loadError && (
        <div className="notice notice--danger" role="alert">
          {loadError}
        </div>
      )}

      <div className="detail-grid">
        <article className="report-panel">
          <header className="report-panel__head">
            <div>
              <span className="page-kicker">Research artifact</span>
              <h2>Report</h2>
            </div>
            <div className="report-panel__meta">
              {artifact?.bytes ? <span>{formatBytes(artifact.bytes)}</span> : null}
              {artifact?.source_count ? (
                <span>{artifact.source_count} sources</span>
              ) : null}
              {remote?.updated_at ? <span>{formatClock(remote.updated_at)}</span> : null}
            </div>
          </header>

          {report ? (
            <div className="report-body">
              <ReactMarkdown
                remarkPlugins={[remarkGfm]}
                components={{
                  a: ({ href, children }) => (
                    <a href={href} target="_blank" rel="noreferrer">
                      {children}
                    </a>
                  ),
                }}
              >
                {report}
              </ReactMarkdown>
            </div>
          ) : reportLoading ? (
            <div className="report-state">
              <Loader2 size={18} className="spin" />
              <strong>Loading report</strong>
              <span>Reading the shared artifact store.</span>
            </div>
          ) : reportError ? (
            <div className="report-state report-state--error">
              <FileText size={20} />
              <strong>Report unavailable</strong>
              <span>{reportError}</span>
            </div>
          ) : task.status === 'failed' ? (
            <div className="report-state report-state--error">
              <FileText size={20} />
              <strong>Run failed</strong>
              <span>{remote?.error || 'The agent did not produce a report.'}</span>
            </div>
          ) : task.name !== 'deep-research' ? (
            <div className="report-state">
              <FileText size={20} />
              <strong>No report for this task type</strong>
              <span>Only deep research runs produce a Markdown artifact.</span>
            </div>
          ) : (
            <div className="report-state">
              <span className={`wait-dot${task.status === 'running' ? ' is-live' : ''}`} />
              <strong>{task.status === 'running' ? 'Research in progress' : 'Waiting for a worker'}</strong>
              <span>
                The report will appear here when the remote execution completes. This page
                refreshes on its own.
              </span>
            </div>
          )}
        </article>

        <aside className="detail-rail">
          <section className="ledger" aria-labelledby="ledger-title">
            <header className="ledger__head">
              <h2 id="ledger-title">Run ledger</h2>
              <Status status={remote?.status ?? task.status} quiet />
            </header>

            <dl className="meta-list">
              <MetaRow label="Execution">
                {executionId ? (
                  <span className="inline-copy">
                    <span className="mono" title={executionId}>
                      {executionId}
                    </span>
                    <CopyButton value={executionId} label="Copy execution ID" />
                  </span>
                ) : (
                  <span className="muted">not bound yet</span>
                )}
              </MetaRow>
              <MetaRow label="Worker lease">
                {worker ? (
                  <span className="mono" title={worker}>
                    {worker}
                  </span>
                ) : (
                  <span className="muted">released</span>
                )}
              </MetaRow>
              <MetaRow label="Node">
                {nodeId ? <span className="mono">{nodeId}</span> : <span className="muted">—</span>}
              </MetaRow>
              <MetaRow label="Attempt">
                <span className="mono">
                  {task.attempt} of {task.max_attempts}
                </span>
              </MetaRow>
              <MetaRow label="Remote state">
                {remote ? <Status status={remote.status} quiet /> : <span className="muted">—</span>}
              </MetaRow>
              <MetaRow label="Report">
                <span className="mono">{formatBytes(artifact?.bytes ?? remote?.report_bytes)}</span>
              </MetaRow>
              <MetaRow label="Duration">
                <span className="mono">{formatDuration(duration)}</span>
              </MetaRow>
              <MetaRow label="SHA-256">
                {artifact?.sha256 ?? remote?.report_sha256 ? (
                  <span className="inline-copy">
                    <span className="mono" title={artifact?.sha256 ?? remote?.report_sha256}>
                      {shortId(artifact?.sha256 ?? remote?.report_sha256 ?? '', 10, 6)}
                    </span>
                    <CopyButton
                      value={artifact?.sha256 ?? remote?.report_sha256 ?? ''}
                      label="Copy SHA-256"
                    />
                  </span>
                ) : (
                  <span className="muted">—</span>
                )}
              </MetaRow>
            </dl>

            {remote?.error && (
              <div className="ledger__error">
                <strong>Remote error</strong>
                <span>{remote.error}</span>
              </div>
            )}
          </section>

          <section className="ledger ledger--wire" aria-labelledby="wire-title">
            <header className="ledger__head">
              <h2 id="wire-title">Execution wire</h2>
              <span className="rail-pulse is-live">
                <span className="status__dot" aria-hidden="true" />
                actual
              </span>
            </header>
            <ExecutionWire task={task} execution={execution} artifact={artifact} />
          </section>

          <a
            className="rail-link"
            href={`/api/tasks/${task.id}/execution`}
            target="_blank"
            rel="noreferrer"
          >
            Inspect execution JSON <ArrowUpRight size={13} />
          </a>
        </aside>
      </div>
    </div>
  );
}
