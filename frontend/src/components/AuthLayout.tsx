import type { ReactNode } from 'react';
import { BrandMark } from './BrandMark';

export function AuthLayout({
  kicker,
  title,
  lede,
  children,
  footer,
}: {
  kicker: string;
  title: string;
  lede: string;
  children: ReactNode;
  footer: ReactNode;
}) {
  return (
    <div className="auth-page">
      <aside className="auth-brand">
        <div className="auth-brand__top">
          <span className="brand-mark-wrap">
            <BrandMark />
          </span>
          <span className="auth-brand__name">
            <strong>TaskFlow</strong>
            <small>research control plane</small>
          </span>
        </div>

        <div className="auth-brand__body">
          <span className="page-kicker">Research operations</span>
          <h1>
            Commission the question.
            <br />
            Keep the evidence.
          </h1>
          <p>
            Every run is leased, fenced and recorded. Read the execution wire,
            the sources and the report — never a mocked number.
          </p>
        </div>

        <div className="auth-brand__foot">
          <span>Lease · Heartbeat · Recovery</span>
          <span>Execution ledger</span>
        </div>
      </aside>

      <main className="auth-panel">
        <div className="auth-card">
          <header className="auth-card__head">
            <span className="page-kicker">{kicker}</span>
            <h2>{title}</h2>
            <p>{lede}</p>
          </header>

          {children}

          <footer className="auth-card__foot">{footer}</footer>
        </div>
      </main>
    </div>
  );
}
