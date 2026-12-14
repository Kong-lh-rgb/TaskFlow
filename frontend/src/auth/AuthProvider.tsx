import {
  createContext,
  useCallback,
  useContext,
  useEffect,
  useMemo,
  useState,
  type ReactNode,
} from 'react';
import {
  ApiError,
  getMe,
  login as loginRequest,
  logout as logoutRequest,
  register as registerRequest,
} from '../api';
import type { User } from '../types';

type AuthStatus = 'loading' | 'authenticated' | 'anonymous';

interface AuthContextValue {
  status: AuthStatus;
  user: User | null;
  login: (email: string, password: string) => Promise<void>;
  register: (email: string, password: string) => Promise<void>;
  logout: () => Promise<void>;
}

const AuthContext = createContext<AuthContextValue | null>(null);

export function useAuth(): AuthContextValue {
  const value = useContext(AuthContext);
  if (!value) throw new Error('useAuth must be used inside AuthProvider');
  return value;
}

export function AuthProvider({ children }: { children: ReactNode }) {
  const [status, setStatus] = useState<AuthStatus>('loading');
  const [user, setUser] = useState<User | null>(null);

  useEffect(() => {
    let cancelled = false;
    const controller = new AbortController();

    getMe(controller.signal)
      .then((next) => {
        if (cancelled) return;
        setUser(next);
        setStatus('authenticated');
      })
      .catch((error) => {
        if (cancelled) return;
        if (error instanceof DOMException && error.name === 'AbortError') return;
        if (!(error instanceof ApiError) || error.status !== 401) {
          console.warn('Session check failed:', error);
        }
        setUser(null);
        setStatus('anonymous');
      });

    return () => {
      cancelled = true;
      controller.abort();
    };
  }, []);

  useEffect(() => {
    function onUnauthorized() {
      setUser(null);
      setStatus('anonymous');
    }

    window.addEventListener('taskflow:unauthorized', onUnauthorized);
    return () => {
      window.removeEventListener('taskflow:unauthorized', onUnauthorized);
    };
  }, []);

  const login = useCallback(async (email: string, password: string) => {
    const next = await loginRequest(email, password);
    setUser(next);
    setStatus('authenticated');
  }, []);

  const register = useCallback(async (email: string, password: string) => {
    const next = await registerRequest(email, password);
    setUser(next);
    setStatus('authenticated');
  }, []);

  const logout = useCallback(async () => {
    try {
      await logoutRequest();
    } catch {
      // Clear the local view even if the API is unreachable; the server
      // session will expire on its own TTL.
    } finally {
      setUser(null);
      setStatus('anonymous');
    }
  }, []);

  const value = useMemo(
    () => ({ status, user, login, register, logout }),
    [status, user, login, register, logout],
  );

  return <AuthContext.Provider value={value}>{children}</AuthContext.Provider>;
}
