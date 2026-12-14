import { ArrowRight, Loader2 } from 'lucide-react';
import { useState } from 'react';
import { Link, Navigate, useLocation, useNavigate } from 'react-router-dom';
import { ApiError } from '../api';
import { AuthLayout } from '../components/AuthLayout';
import { useAuth } from '../auth/AuthProvider';

interface LocationState {
  from?: string;
}

export function Login() {
  const { status, login } = useAuth();
  const navigate = useNavigate();
  const location = useLocation();
  const from = (location.state as LocationState | null)?.from ?? '/';

  const [email, setEmail] = useState('');
  const [password, setPassword] = useState('');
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

    setSubmitting(true);
    setError('');
    try {
      await login(email.trim(), password);
      navigate(from, { replace: true });
    } catch (cause) {
      if (cause instanceof ApiError) {
        if (cause.status === 401) {
          setError('Email or password is incorrect.');
        } else if (cause.status === 429) {
          setError(
            `Too many attempts. Try again in ${cause.retryAfter ?? 60}s.`,
          );
        } else if (cause.status === 503) {
          setError('Authentication is temporarily unavailable. Try again shortly.');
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
      kicker="Sign in"
      title="Return to the control plane."
      lede="Your runs, execution details and reports are private to your account."
      footer={
        <>
          New to TaskFlow? <Link to="/register">Create an account</Link>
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
            autoComplete="current-password"
            placeholder="Your password"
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
          disabled={submitting || !email.trim() || !password}
        >
          {submitting ? <Loader2 size={15} className="spin" /> : null}
          {submitting ? 'Signing in' : 'Sign in'}
          {!submitting ? <ArrowRight size={15} /> : null}
        </button>
      </form>
    </AuthLayout>
  );
}
