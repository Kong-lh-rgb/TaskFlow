import { ArrowRight, Loader2 } from 'lucide-react';
import { useState } from 'react';
import { Link, Navigate, useLocation, useNavigate } from 'react-router-dom';
import { ApiError } from '../api';
import { AuthLayout } from '../components/AuthLayout';
import { useAuth } from '../auth/AuthProvider';

interface LocationState {
  from?: string;
}

export function Register() {
  const { status, register } = useAuth();
  const navigate = useNavigate();
  const location = useLocation();
  const from = (location.state as LocationState | null)?.from ?? '/';

  const [email, setEmail] = useState('');
  const [password, setPassword] = useState('');
  const [confirm, setConfirm] = useState('');
  const [submitting, setSubmitting] = useState(false);
  const [error, setError] = useState('');

  if (status === 'loading') {
    return (
      <div className="auth-loading" role="status">
        <span className="status__dot" aria-hidden="true" />
        Checking session
      </div>
    );
  }

  if (status === 'authenticated') {
    return <Navigate to={from} replace />;
  }

  async function submit(event: React.FormEvent) {
    event.preventDefault();
    if (submitting) return;

    if (password.length < 8) {
      setError('Use at least 8 characters for your password.');
      return;
    }
    if (password !== confirm) {
      setError('The passwords do not match.');
      return;
    }

    setSubmitting(true);
    setError('');
    try {
      await register(email.trim(), password);
      navigate(from, { replace: true });
    } catch (cause) {
      if (cause instanceof ApiError) {
        if (cause.status === 409) {
          setError('That email is already registered.');
        } else if (cause.status === 429) {
          setError(
            `Too many attempts. Try again in ${cause.retryAfter ?? 60}s.`,
          );
        } else if (cause.status === 503) {
          setError('Registration is temporarily unavailable. Try again shortly.');
        } else {
          setError(cause.message);
        }
      } else {
        setError('Could not reach the TaskFlow API. Check that it is running.');
      }
    } finally {
      setSubmitting(false);
    }
  }

  return (
    <AuthLayout
      kicker="Create account"
      title="Open your research ledger."
      lede="Each account owns its runs, execution bindings and reports."
      footer={
        <>
          Already have an account? <Link to="/login">Sign in</Link>
        </>
      }
    >
      <form className="auth-form" onSubmit={submit}>
        <label className="field">
          <span className="field__label">Email</span>
          <input
            type="email"
            value={email}
            onChange={(event) => setEmail(event.target.value)}
            autoComplete="email"
            placeholder="you@example.com"
            required
            autoFocus
          />
        </label>

        <label className="field">
          <span className="field__label">Password</span>
          <input
            type="password"
            value={password}
            onChange={(event) => setPassword(event.target.value)}
            autoComplete="new-password"
            placeholder="At least 8 characters"
            minLength={8}
            required
          />
          <span className="field__hint">
            Stored as an Argon2id hash. Never sent back to the browser.
          </span>
        </label>

        <label className="field">
          <span className="field__label">Confirm password</span>
          <input
            type="password"
            value={confirm}
            onChange={(event) => setConfirm(event.target.value)}
            autoComplete="new-password"
            placeholder="Repeat the password"
            required
          />
        </label>

        {error && (
          <div className="form-error" role="alert">
            {error}
          </div>
        )}

        <button
          type="submit"
          className="button button--primary button--full"
          disabled={submitting || !email.trim() || !password || !confirm}
        >
          {submitting ? <Loader2 size={15} className="spin" /> : null}
          {submitting ? 'Creating account' : 'Create account'}
          {!submitting ? <ArrowRight size={15} /> : null}
        </button>
      </form>
    </AuthLayout>
  );
}
