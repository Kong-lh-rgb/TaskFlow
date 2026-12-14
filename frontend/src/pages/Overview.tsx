import {
  ArrowRight,
  ArrowUpRight,
  RefreshCw,
  Search,
} from 'lucide-react';
import { useEffect, useMemo, useState } from 'react';
import { Link, useNavigate, useSearchParams } from 'react-router-dom';
import {
  getDashboardSummary,
  getSystemMetrics,
  listTasks,
} from '../api';
import { useNewRun } from '../components/NewRunProvider';
import { Status } from '../components/Status';
import type { DashboardSummary, SystemMetrics, Task } from '../types';
import {
  formatAge,
  formatClock,
  formatDuration,
  parseArtifact,
  parseResearchInput,
  plural,
  taskTitle,
} from '../utils';

type Filter = 'all' | 'pending' | 'running' | 'completed' | 'failed' | 'deep-research';

const FILTERS: { value: Filter; label: string }[] = [
  { value: 'all', label: 'All' },
  { value: 'pending', label: 'Queued' },
  { value: 'running', label: 'Running' },
  { value: 'completed', label: 'Completed' },
  { value: 'failed', label: 'Failed' },
  { value: 'deep-research', label: 'Deep research' },
];

function metric(value: number | undefined, digits = 0): string {
  if (value === undefined || Number.isNaN(value)) return '—';
  return digits === 0 ? Math.round(value).toLocaleString() : value.toFixed(digits);
}

export function Overview() {
  const navigate = useNavigate();
  const { open } = useNewRun();
  const [searchParams] = useSearchParams();
  const [tasks, setTasks] = useState<Task[]>([]);
  const [summary, setSummary] = useState<DashboardSummary | null>(null);
  const [metrics, setMetrics] = useState<SystemMetrics | null>(null);
  const [error, setError] = useState('');
  const [systemError, setSystemError] = useState('');
  const [filter, setFilter] = useState<Filter>('all');
  const [query, setQuery] = useState('');
  const [refreshing, setRefreshing] = useState(false);
  const [lastUpdated, setLastUpdated] = useState<Date | null>(null);
  const [visibleLimit, setVisibleLimit] = useState(18);

  const focus = searchParams.get('focus');

  useEffect(() => {
    if (focus === 'runs' || focus === 'system') {
      const target = document.getElementById(focus === 'runs' ? 'runs' : 'system');
      target?.scrollIntoView({ behavior: 'smooth', block: 'start' });
    }
  }, [focus]);

  useEffect(() => {
    let cancelled = false;
    const controller = new AbortController();

    async function loadTasks() {
      try {
        const next = await listTasks(controller.signal);
        if (cancelled) return;
        setTasks(next);
        setError('');
        setLastUpdated(new Date());
      } catch (cause) {
        if (cancelled || (cause instanceof DOMException && cause.name === 'AbortError')) return;
        setError('Task list is unavailable. The API may be offline.');
      }
    }

    async function loadSystem() {
      try {
        const [nextSummary, nextMetrics] = await Promise.all([
          getDashboardSummary(controller.signal),
          getSystemMetrics(controller.signal),
        ]);
        if (cancelled) return;
        setSummary(nextSummary);
        setMetrics(nextMetrics);
        setSystemError('');
      } catch (cause) {
        if (cancelled || (cause instanceof DOMException && cause.name === 'AbortError')) return;
        setSystemError('System telemetry is unavailable.');
      }
    }

    loadTasks();
    loadSystem();
    const taskTimer = window.setInterval(loadTasks, 3000);
    const systemTimer = window.setInterval(loadSystem, 6000);
    return () => {
      cancelled = true;
      controller.abort();
      window.clearInterval(taskTimer);
      window.clearInterval(systemTimer);
    };
  }, []);

  useEffect(() => {
    setVisibleLimit(18);
  }, [filter, query]);

  const filtered = useMemo(() => {
    const needle = query.trim().toLowerCase();
    return tasks.filter((task) => {
      if (filter === 'deep-research' && task.name !== 'deep-research') return false;
      if (filter !== 'all' && filter !== 'deep-research' && task.status !== filter) return false;
      if (!needle) return true;
      return (
        taskTitle(task).toLowerCase().includes(needle) ||
        String(task.id).includes(needle) ||
        task.name.toLowerCase().includes(needle)
      );
    });
  }, [tasks, filter, query]);

  async function refresh() {
    setRefreshing(true);
    try {
      const next = await listTasks();
      setTasks(next);
      setError('');
      setLastUpdated(new Date());
    } catch {
      setError('Refresh failed. The API may be offline.');
    } finally {
      setRefreshing(false);
    }
  }

  const running = summary?.tasks.running ?? 0;
  const deepRunning = tasks.filter(
    (task) => task.name === 'deep-research' && task.status === 'running',
  ).length;

  return (
    <div className="page page--overview">
      <header className="page-head">
        <div>
          <span className="page-kicker">Research operations</span>
          <h1>Research control plane</h1>
          <p className="page-deck">
            Commission a run, watch its execution, and read the evidence.
          </p>
        </div>
        <div className="page-head__aside">
          <div className={`live-note${running > 0 ? ' is-live' : ''}`}>
            <span className="status__dot" aria-hidden="true" />
            <span>
              <strong>
                {summary ? `${running} ${plural(running, 'run')} in flight` : 'Reading system state'}
              </strong>
              <small>
                {deepRunning > 0
                  ? `${deepRunning} deep research active`
                  : lastUpdated
                    ? `updated ${formatAge(lastUpdated.toISOString())}`
                    : 'connecting to API'}
              </small>
            </span>
          </div>
        </div>
      </header>

      <section className="signal-band" aria-label="Task state">
        {[
          { key: 'running', label: 'Running', value: summary?.tasks.running },
          { key: 'pending', label: 'Queued', value: summary?.tasks.pending },
          { key: 'completed', label: 'Completed', value: summary?.tasks.completed },
          { key: 'failed', label: 'Failed', value: summary?.tasks.failed },
        ].map((item) => (
          <button
            key={item.key}
            type="button"
            className={`signal signal--${item.key}`}
            onClick={() => {
              setFilter(item.key as Filter);
              document.getElementById('runs')?.scrollIntoView({ behavior: 'smooth' });
            }}
          >
            <span>{item.label}</span>
            <strong>{item.value === undefined ? '—' : metric(item.value)}</strong>
            <small>
              {item.key === 'running'
                ? 'in flight'
                : item.key === 'pending'
                  ? 'awaiting claim'
                  : item.key === 'completed'
                    ? 'settled'
                    : 'needs attention'}
            </small>
          </button>
        ))}
        <div className="signal signal--static">
          <span>Worker leases</span>
          <strong>{summary ? metric(summary.running_lease_owners) : '—'}</strong>
          <small>owners holding work</small>
        </div>
      </section>

      {error && (
        <div className="notice notice--danger" role="alert">
          <strong>API unavailable.</strong> {error}
        </div>
      )}

      <div className="overview-grid">
        <section className="runs-panel" id="runs" aria-labelledby="runs-title">
          <header className="section-head">
            <div>
              <h2 id="runs-title">Runs</h2>
              <p>
                {tasks.length} {plural(tasks.length, 'task')} in the current window
                {lastUpdated ? ` · refreshed ${formatAge(lastUpdated.toISOString())}` : ''}
              </p>
            </div>
            <button
              type="button"
              className="icon-button"
              onClick={refresh}
              aria-label="Refresh task list"
              title="Refresh"
              disabled={refreshing}
            >
              <RefreshCw size={15} className={refreshing ? 'spin' : ''} />
            </button>
          </header>

          <div className="runs-toolbar">
            <div className="filter-tabs" role="tablist" aria-label="Filter runs">
              {FILTERS.map((item) => {
                const count =
                  item.value === 'all'
                    ? tasks.length
                    : item.value === 'deep-research'
                      ? tasks.filter((task) => task.name === 'deep-research').length
                      : tasks.filter((task) => task.status === item.value).length;
                return (
                  <button
                    key={item.value}
                    type="button"
                    role="tab"
                    aria-selected={filter === item.value}
                    className={`filter-tab${filter === item.value ? ' is-active' : ''}`}
                    onClick={() => setFilter(item.value)}
                  >
                    {item.label}
                    <span>{count}</span>
                  </button>
                );
              })}
            </div>
            <label className="search">
              <Search size={14} />
              <input
                value={query}
                onChange={(event) => setQuery(event.target.value)}
                placeholder="Filter by question or ID"
                aria-label="Filter runs"
              />
            </label>
          </div>

          <div className="table-wrap">
            <table className="run-table">
              <thead>
                <tr>
                  <th scope="col">Run</th>
                  <th scope="col">Attempt</th>
                  <th scope="col">Age</th>
                  <th scope="col">Duration</th>
                  <th scope="col" aria-label="Open" />
                </tr>
              </thead>
              <tbody>
                {filtered.slice(0, visibleLimit).map((task) => {
                  const artifact = parseArtifact(task.result);
                  const input = parseResearchInput(task.description);
                  return (
                    <tr
                      key={task.id}
                      tabIndex={0}
                      className="run-row"
                      onClick={() => navigate(`/tasks/${task.id}`)}
                      onKeyDown={(event) => {
                        if (event.key === 'Enter' || event.key === ' ') {
                          event.preventDefault();
                          navigate(`/tasks/${task.id}`);
                        }
                      }}
                    >
                      <td>
                        <div className="run-title">
                          <Status status={task.status} />
                          <span className="run-title__text">{taskTitle(task)}</span>
                          <span className="run-title__id">#{task.id}</span>
                        </div>
                        <div className="run-subline">
                          <span className="type-label">
                            {task.name === 'deep-research' ? 'Deep research' : task.name}
                          </span>
                          {input && (
                            <span className="run-subline__sep">·</span>
                          )}
                          {input && (
                            <span>{input.report_type.replaceAll('_', ' ')}</span>
                          )}
                        </div>
                      </td>
                      <td className="mono">
                        {task.attempt}
                        <span className="muted">/{task.max_attempts}</span>
                      </td>
                      <td className="mono muted">{formatAge(task.created_at)}</td>
                      <td className="mono">
                        {artifact?.duration_ms
                          ? formatDuration(artifact.duration_ms)
                          : task.status === 'running'
                            ? 'live'
                            : '—'}
                      </td>
                      <td className="run-open">
                        <ArrowUpRight size={14} />
                      </td>
                    </tr>
                  );
                })}
              </tbody>
            </table>

            {filtered.length > visibleLimit && (
              <div className="table-more">
                <span>
                  Showing {visibleLimit} of {filtered.length} runs
                </span>
                <button
                  type="button"
                  className="text-button"
                  onClick={() => setVisibleLimit((value) => value + 24)}
                >
                  Show more <ArrowRight size={13} />
                </button>
              </div>
            )}

            {filtered.length === 0 && (
              <div className="empty-state">
                <p className="empty-state__title">
                  {tasks.length === 0 ? 'No runs yet.' : 'No runs match this view.'}
                </p>
                <p>
                  {tasks.length === 0
                    ? 'The control plane is quiet. Commission a research question to begin.'
                    : 'Clear the search or choose another state to widen the ledger.'}
                </p>
                {tasks.length === 0 && (
                  <button type="button" className="button button--primary" onClick={open}>
                    Start a research run
                    <ArrowRight size={15} />
                  </button>
                )}
              </div>
            )}
          </div>
        </section>

        <aside className="system-rail" id="system" aria-labelledby="system-title">
          <header className="section-head section-head--rail">
            <div>
              <h2 id="system-title">System</h2>
              <p>Read from the API and Prometheus.</p>
            </div>
            <span className={`rail-pulse${metrics?.available ? ' is-live' : ''}`}>
              <span className="status__dot" aria-hidden="true" />
              {metrics?.available ? 'live' : 'offline'}
            </span>
          </header>

          {systemError && (
            <div className="rail-callout rail-callout--danger">
              {systemError}
            </div>
          )}

          <div className="rail-section">
            <div className="rail-label">Control plane</div>
            <dl className="metric-list">
              <div>
                <dt>API / database</dt>
                <dd>{summary ? 'Online' : '—'}</dd>
              </div>
              <div>
                <dt>Scrape targets</dt>
                <dd>{metrics?.available ? metric(metrics.targets_up) : '—'}</dd>
              </div>
              <div>
                <dt>Active executor tasks</dt>
                <dd>{metrics?.available ? metric(metrics.active_tasks) : '—'}</dd>
              </div>
              <div>
                <dt>HTTP throughput</dt>
                <dd>{metrics?.available ? `${metric(metrics.http_rps, 2)}/s` : '—'}</dd>
              </div>
            </dl>
          </div>

          <div className="rail-section">
            <div className="rail-label">Last hour</div>
            <div className="mini-metrics">
              <div>
                <strong>{metrics?.available ? metric(metrics.completed_1h) : '—'}</strong>
                <span>completed</span>
              </div>
              <div>
                <strong>{metrics?.available ? metric(metrics.failed_1h) : '—'}</strong>
                <span>failed</span>
              </div>
              <div>
                <strong>{metrics?.available ? metric(metrics.retries_1h) : '—'}</strong>
                <span>retries</span>
              </div>
              <div>
                <strong>{metrics?.available ? metric(metrics.recovery_1h) : '—'}</strong>
                <span>recoveries</span>
              </div>
            </div>
            {!metrics?.available && metrics?.error && (
              <p className="rail-note">{metrics.error}</p>
            )}
          </div>

          <div className="rail-section">
            <div className="rail-label">Execution nodes</div>
            {summary?.nodes?.length ? (
              <ul className="node-list">
                {summary.nodes.map((node) => (
                  <li key={node.node_id}>
                    <div className="node-list__name">
                      <span className="node-dot" aria-hidden="true" />
                      {node.node_id}
                    </div>
                    <div className="node-list__stats">
                      <span>{node.completed} completed</span>
                      <span>{node.running} running</span>
                      {node.failed > 0 && <span className="danger-text">{node.failed} failed</span>}
                    </div>
                  </li>
                ))}
              </ul>
            ) : (
              <p className="rail-note">No remote execution has been bound yet.</p>
            )}
          </div>

          <div className="rail-section">
            <div className="rail-label">Task mix</div>
            <ul className="mix-list">
              {Object.entries(summary?.task_types ?? {}).map(([name, count]) => {
                const max = Math.max(1, ...Object.values(summary?.task_types ?? {}));
                return (
                  <li key={name}>
                    <span>{name}</span>
                    <div className="mix-bar">
                      <i style={{ width: `${Math.max(4, (count / max) * 100)}%` }} />
                    </div>
                    <strong>{count}</strong>
                  </li>
                );
              })}
              {!summary?.task_types || Object.keys(summary.task_types).length === 0 ? (
                <li className="rail-note">No task history yet.</li>
              ) : null}
            </ul>
          </div>

          <footer className="rail-foot">
            {metrics?.checked_at ? `Metrics checked ${formatClock(metrics.checked_at)}` : 'Awaiting metrics'}
            <Link to="/?focus=runs" className="rail-foot__link">
              View ledger <ArrowRight size={12} />
            </Link>
          </footer>
        </aside>
      </div>
    </div>
  );
}
