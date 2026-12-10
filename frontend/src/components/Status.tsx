import { statusLabel, statusTone } from '../utils';

interface StatusProps {
  status: string;
  quiet?: boolean;
}

export function Status({ status, quiet = false }: StatusProps) {
  const tone = statusTone(status);
  return (
    <span className={`status status--${tone}${quiet ? ' status--quiet' : ''}`}>
      <span className="status__dot" aria-hidden="true" />
      {statusLabel(status)}
    </span>
  );
}
