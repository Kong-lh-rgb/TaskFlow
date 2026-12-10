import {
  Activity,
  ArrowUpRight,
  FileClock,
  LayoutGrid,
  Plus,
  Server,
} from 'lucide-react';
import { useEffect, useState } from 'react';
import {
  Link,
  Outlet,
  useLocation,
  useSearchParams,
} from 'react-router-dom';
import { getDashboardSummary } from '../api';
import type { DashboardSummary } from '../types';
import { useNewRun } from './NewRunProvider';

type ApiState = 'connecting' | 'online' | 'offline';

function BrandMark() {
  return (
    <svg viewBox="0 0 28 28" aria-hidden="true" className="brand-mark">
      <rect x="2" y="2" width="24" height="24" rx="5" fill="currentColor" />
      <path d="M8 18.5V9.5h3.2v6h3.4v3H8Z" fill="#0b1719" />
      <path d="M15.8 9.5h4.2v9h-4.2v-3h1.4v-3h-1.4v-3Z" fill="#0b1719" opacity=".72" />
    </svg>
  );
}

export function Shell() {
  const { open } = useNewRun();
  const location = useLocation();
  const [searchParams] = useSearchParams();
  const [summary, setSummary] = useState<DashboardSummary | null>(null);
  const [apiState, setApiState] = useState<ApiState>('connecting');

  const isDetail = location.pathname.startsWith('/tasks/');
  const focus = searchParams.get('focus');
  const title = isDetail ? 'Run detail' : 'Overview';

  useEffect(() => {
    let cancelled = false;
    const controller = new AbortController();

    async function load() {
      try {
        const next = await getDashboardSummary(controller.signal);
        if (cancelled) return;
        setSummary(next);
        setApiState('online');
      } catch (error) {
        if (cancelled || (error instanceof DOMException && error.name === 'AbortError')) return;
        setApiState('offline');
      }
    }

    load();
    const timer = window.setInterval(load, 12000);
    return () => {
      cancelled = true;
      controller.abort();
      window.clearInterval(timer);
    };
  }, []);

  const overviewActive = !isDetail && focus !== 'runs' && focus !== 'system';
  const runsActive = isDetail || (!isDetail && focus === 'runs');
  const systemActive = !isDetail && focus === 'system';

  return (
    <div className="shell">
      <aside className="sidebar">
        <Link to="/" className="brand" aria-label="TaskFlow overview">
          <BrandMark />
          <span>
            <strong>TaskFlow</strong>
            <small>control plane</small>
          </span>
        </Link>

        <button type="button" className="new-run" onClick={open}>
          <Plus size={15} />
          <span className="new-run__label">New research</span>
          <span className="new-run__key">N</span>
        </button>

        <nav className="nav" aria-label="Primary">
          <Link
            to="/"
            className={`nav__item${overviewActive ? ' is-active' : ''}`}
          >
            <LayoutGrid size={16} />
            <span>Overview</span>
          </Link>
          <Link
            to="/?focus=runs"
            className={`nav__item${runsActive ? ' is-active' : ''}`}
          >
            <FileClock size={16} />
            <span>Research runs</span>
          </Link>
          <Link
            to="/?focus=system"
            className={`nav__item${systemActive ? ' is-active' : ''}`}
          >
            <Activity size={16} />
            <span>System</span>
          </Link>
        </nav>

        <div className="sidebar__spacer" />

        <div className="sidebar__foot">
          <div className={`api-state api-state--${apiState}`}>
            <span className="status__dot" aria-hidden="true" />
            <span>
              <strong>TaskFlow API</strong>
              <small>
                {apiState === 'online'
                  ? 'connected'
                  : apiState === 'offline'
                    ? 'unreachable'
                    : 'connecting'}
              </small>
            </span>
          </div>
          <div className="sidebar__meta">
            <Server size={13} />
            {summary?.nodes.length
              ? `${summary.nodes.length} execution node${summary.nodes.length === 1 ? '' : 's'}`
              : 'No execution nodes yet'}
          </div>
        </div>
      </aside>

      <div className="workspace">
        <header className="topbar">
          <div className="breadcrumb">
            <span>TaskFlow</span>
            <span className="breadcrumb__slash">/</span>
            <span className="breadcrumb__current">{title}</span>
          </div>
          <div className="topbar__actions">
            <a
              className="text-link"
              href="http://127.0.0.1:9091"
              target="_blank"
              rel="noreferrer"
            >
              Prometheus <ArrowUpRight size={13} />
            </a>
            <button type="button" className="button button--quiet" onClick={open}>
              <Plus size={14} />
              New research
            </button>
          </div>
        </header>

        <main className="main">
          <Outlet />
        </main>
      </div>
    </div>
  );
}
