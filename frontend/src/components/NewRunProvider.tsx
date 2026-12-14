import { ArrowRight, Loader2, Plus, X } from 'lucide-react';
import {
  createContext,
  useContext,
  useEffect,
  useId,
  useRef,
  useState,
  type ReactNode,
} from 'react';
import { useNavigate } from 'react-router-dom';
import { ApiError, createResearchTask } from '../api';

interface NewRunContextValue {
  open: () => void;
}

const NewRunContext = createContext<NewRunContextValue | null>(null);

export function useNewRun(): NewRunContextValue {
  const value = useContext(NewRunContext);
  if (!value) throw new Error('useNewRun must be used inside NewRunProvider');
  return value;
}

const REPORT_TYPES = [
  { value: 'research_report', label: 'Research report', detail: 'Structured synthesis with sources' },
  { value: 'detailed_report', label: 'Detailed report', detail: 'Longer analysis and context' },
  { value: 'resource_report', label: 'Resource report', detail: 'Collected references and material' },
  { value: 'outline_report', label: 'Outline', detail: 'A research plan before writing' },
];

export function NewRunProvider({ children }: { children: ReactNode }) {
  const [isOpen, setIsOpen] = useState(false);
  const [query, setQuery] = useState('');
  const [reportType, setReportType] = useState('research_report');
  const [submitting, setSubmitting] = useState(false);
  const [error, setError] = useState('');
  const navigate = useNavigate();
  const textareaRef = useRef<HTMLTextAreaElement>(null);
  const titleId = useId();

  function open() {
    setError('');
    setIsOpen(true);
  }

  function close() {
    if (submitting) return;
    setIsOpen(false);
  }

  useEffect(() => {
    const onShortcut = (event: KeyboardEvent) => {
      if (isOpen || event.metaKey || event.ctrlKey || event.altKey) return;
      const target = event.target as HTMLElement | null;
      if (
        target &&
        (target.tagName === 'INPUT' ||
          target.tagName === 'TEXTAREA' ||
          target.tagName === 'SELECT' ||
          target.isContentEditable)
      ) {
        return;
      }
      if (event.key.toLowerCase() === 'n') {
        event.preventDefault();
        open();
      }
    };
    window.addEventListener('keydown', onShortcut);
    return () => window.removeEventListener('keydown', onShortcut);
  }, [isOpen]);

  useEffect(() => {
    if (!isOpen) return;
    const timer = window.setTimeout(() => textareaRef.current?.focus(), 80);
    const onKeyDown = (event: KeyboardEvent) => {
      if (event.key === 'Escape' && !submitting) setIsOpen(false);
    };
    document.addEventListener('keydown', onKeyDown);
    const previousOverflow = document.body.style.overflow;
    document.body.style.overflow = 'hidden';
    return () => {
      window.clearTimeout(timer);
      document.removeEventListener('keydown', onKeyDown);
      document.body.style.overflow = previousOverflow;
    };
  }, [isOpen, submitting]);

  async function submit(event: React.FormEvent) {
    event.preventDefault();
    const trimmed = query.trim();
    if (trimmed.length < 4 || submitting) return;

    setSubmitting(true);
    setError('');
    try {
      const task = await createResearchTask(trimmed, reportType);
      setIsOpen(false);
      setQuery('');
      navigate(`/tasks/${task.id}`);
    } catch (cause) {
      if (cause instanceof ApiError) {
        if (cause.status === 429) {
          setError(
            `Rate limit reached. Try again in ${cause.retryAfter ?? 60}s.`,
          );
        } else if (cause.status === 503) {
          setError(
            'Deep research creation is paused while the rate limiter is unavailable. Your existing runs continue.',
          );
        } else {
          setError(cause.message);
        }
      } else {
        setError('Could not reach the TaskFlow API. Check that the API is running.');
      }
    } finally {
      setSubmitting(false);
    }
  }

  return (
    <NewRunContext.Provider value={{ open }}>
      {children}

      {isOpen && (
        <div className="drawer-layer" role="presentation">
          <button
            type="button"
            className="drawer-scrim"
            aria-label="Close new research panel"
            onClick={close}
          />
          <aside
            className="drawer"
            role="dialog"
            aria-modal="true"
            aria-labelledby={titleId}
          >
            <header className="drawer__head">
              <div>
                <span className="kicker">New run</span>
                <h2 id={titleId}>Commission a research run.</h2>
              </div>
              <button
                type="button"
                className="icon-button"
                onClick={close}
                aria-label="Close"
                disabled={submitting}
              >
                <X size={16} />
              </button>
            </header>

            <form className="drawer__form" onSubmit={submit}>
              <label className="field">
                <span className="field__label">Research question</span>
                <textarea
                  ref={textareaRef}
                  value={query}
                  onChange={(event) => setQuery(event.target.value)}
                  placeholder="What should the agent investigate?"
                  rows={5}
                  maxLength={8000}
                  required
                />
                <span className="field__hint">
                  Be specific. The agent searches PubMed Central and writes a sourced report.
                </span>
              </label>

              <fieldset className="field field--report">
                <legend className="field__label">Report shape</legend>
                <div className="report-types">
                  {REPORT_TYPES.map((option) => (
                    <label
                      key={option.value}
                      className={`report-type${reportType === option.value ? ' is-selected' : ''}`}
                    >
                      <input
                        type="radio"
                        name="report-type"
                        value={option.value}
                        checked={reportType === option.value}
                        onChange={() => setReportType(option.value)}
                      />
                      <span className="report-type__mark" aria-hidden="true">
                        {reportType === option.value ? <Plus size={12} /> : null}
                      </span>
                      <span>
                        <strong>{option.label}</strong>
                        <small>{option.detail}</small>
                      </span>
                    </label>
                  ))}
                </div>
              </fieldset>

              {error && (
                <div className="form-error" role="alert">
                  {error}
                </div>
              )}

              <footer className="drawer__foot">
                <p>
                  Submission is idempotent. A run keeps one execution across worker retries.
                </p>
                <button
                  type="submit"
                  className="button button--primary"
                  disabled={submitting || query.trim().length < 4}
                >
                  {submitting ? <Loader2 size={15} className="spin" /> : null}
                  {submitting ? 'Submitting' : 'Start research'}
                  {!submitting ? <ArrowRight size={15} /> : null}
                </button>
              </footer>
            </form>
          </aside>
        </div>
      )}
    </NewRunContext.Provider>
  );
}
