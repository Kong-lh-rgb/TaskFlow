#!/usr/bin/env bash
# Apply the V3 users/ownership migration to an existing MySQL container.
#
# New MySQL data volumes run migrations/006_*.sql automatically when the
# volume is first initialized. Existing volumes need this script once:
#
#   ./scripts/apply_v3_migration.sh taskflow-stack-mysql-1
#
# The script is re-runnable and does not delete tasks, users or volumes.
set -euo pipefail

container="${1:-}"
if [[ -z "$container" ]]; then
  echo "usage: $0 <mysql-container>" >&2
  exit 2
fi

script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
migration="$script_dir/../migrations/006_users_and_task_ownership.sql"

if [[ ! -f "$migration" ]]; then
  echo "migration not found: $migration" >&2
  exit 1
fi

docker exec -i "$container" sh -c \
  'mysql -u"$MYSQL_USER" -p"$MYSQL_PASSWORD" "$MYSQL_DATABASE"' \
  < "$migration"

echo "V3 migration applied to $container"
