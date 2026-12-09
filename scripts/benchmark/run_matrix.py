#!/usr/bin/env python3
"""TaskFlow 第一轮性能基准实验编排器。

职责：
  * 调整 Compose Worker 副本数，等待 Prometheus target 全部 UP；
  * 每组先跑小规模 warmup，再运行固定规模的受控速率负载；
  * 采样 Docker / MySQL / RabbitMQ 资源指标；
  * 保留每组原始输出，生成汇总 CSV / JSON / Markdown。

用法：
  python3 scripts/benchmark/run_matrix.py --phase all
  python3 scripts/benchmark/run_matrix.py --phase ramp
  python3 scripts/benchmark/run_matrix.py --phase matrix
"""

from __future__ import annotations

import argparse
import csv
import datetime as dt
import json
import os
import re
import shlex
import subprocess
import sys
import threading
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
ENV_PATH = ROOT / ".env"
BENCH_SRC = ROOT / "scripts" / "benchmark"
IMAGE = "taskflow-stack-app:local"
NETWORK = "taskflow-stack_taskflow"
BENCH_BIN_NAME = "benchmark-linux-arm64"


# ---------------------------------------------------------------------------
# 基础工具
# ---------------------------------------------------------------------------


def log(msg: str) -> None:
    print(f"[{dt.datetime.now().strftime('%H:%M:%S')}] {msg}", flush=True)


def run(cmd, *, check=True, text=True, timeout=None, cwd=ROOT, quiet=False):
    if not quiet:
        log("$ " + " ".join(shlex.quote(str(c)) for c in cmd))
    return subprocess.run(
        cmd,
        check=check,
        text=text,
        timeout=timeout,
        cwd=str(cwd),
        stdout=subprocess.PIPE if text else None,
        stderr=subprocess.PIPE if text else None,
    )


def load_env() -> dict[str, str]:
    values: dict[str, str] = {}
    if not ENV_PATH.exists():
        raise SystemExit(".env not found")
    for raw in ENV_PATH.read_text().splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        values[key.strip()] = value.strip().strip('"').strip("'")
    return values


def parse_ts(value: str | None) -> dt.datetime | None:
    if not value:
        return None
    value = value.strip().replace("Z", "+00:00")
    # Python 3.11 的 fromisoformat 不接受任意位数的小数秒。
    # Go 可能输出 5/9 位小数，这里统一补齐/截断到 6 位。
    m = re.match(r"^(.*?)(?:\.(\d+))?([+-]\d\d:\d\d)$", value)
    if not m:
        raise ValueError(f"invalid timestamp: {value}")
    base, frac, tz = m.groups()
    frac = (frac or "")[:6].ljust(6, "0")
    normalized = f"{base}.{frac}{tz}" if frac else f"{base}{tz}"
    return dt.datetime.fromisoformat(normalized).astimezone(dt.timezone.utc)


def iso_now() -> str:
    return dt.datetime.now(dt.timezone.utc).isoformat()


def compose(*args, **kwargs):
    return run(["docker", "compose", *args], **kwargs)


def sql(env: dict[str, str], statement: str, *, root=False) -> list[list[str]]:
    user = "root" if root else env["MYSQL_USER"]
    password = env["MYSQL_ROOT_PASSWORD"] if root else env["MYSQL_PASSWORD"]
    db = env.get("MYSQL_DATABASE", "taskflow")
    inner = (
        f'mysql -N -B -u{shlex.quote(user)} '
        f'-p{shlex.quote(password)} {shlex.quote(db)} -e {shlex.quote(statement)}'
    )
    cp = subprocess.run(
        ["docker", "compose", "exec", "-T", "mysql", "sh", "-c", inner],
        cwd=str(ROOT),
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        timeout=30,
    )
    if cp.returncode != 0:
        raise RuntimeError(f"mysql failed: {cp.stderr.strip()}")
    rows = []
    for line in cp.stdout.splitlines():
        if not line.strip():
            continue
        rows.append(line.split("\t"))
    return rows


def sql_one(env, statement, *, root=False) -> str:
    rows = sql(env, statement, root=root)
    return rows[0][0] if rows else ""


def prom(env, query: str) -> float:
    import urllib.parse
    import urllib.request

    url = (
        "http://127.0.0.1:9091/api/v1/query?"
        + urllib.parse.urlencode({"query": query})
    )
    with urllib.request.urlopen(url, timeout=5) as resp:
        payload = json.load(resp)
    result = payload.get("data", {}).get("result", [])
    if not result:
        return 0.0
    return float(result[0]["value"][1])


def stack_services() -> list[str]:
    cp = run(
        [
            "docker",
            "compose",
            "ps",
            "--format",
            "json",
        ],
        quiet=True,
    )
    services = []
    for line in cp.stdout.splitlines():
        if not line.strip():
            continue
        services.append(json.loads(line).get("Service", ""))
    return services


# ---------------------------------------------------------------------------
# 环境准备与收敛
# ---------------------------------------------------------------------------


def check_host_processes() -> None:
    cp = subprocess.run(
        ["ps", "ax", "-o", "pid=,command="],
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.DEVNULL,
    )
    found = [
        line.strip()
        for line in cp.stdout.splitlines()
        if "/tmp/taskflow" in line and "grep" not in line
    ]
    if found:
        raise SystemExit(
            "host TaskFlow processes are running and may compete for resources:\n"
            + "\n".join(found)
        )


def install_triggers(env: dict[str, str]) -> None:
    n = int(sql_one(env, """
        SELECT COUNT(*) FROM information_schema.triggers
        WHERE trigger_schema = DATABASE()
          AND trigger_name IN ('bench_tasks_ai', 'bench_tasks_au')
    """))
    if n == 2:
        log("benchmark triggers already installed")
        return

    log("installing benchmark transition triggers as MySQL root")
    clause = (
        "SET GLOBAL log_bin_trust_function_creators = 1; "
        if sql_one(env, "SELECT @@log_bin", root=True) not in ("0", "")
        else ""
    )
    if clause:
        sql(env, clause, root=True)

    sqlfile = BENCH_SRC / "sql" / "transitions.sql"
    inner = (
        f'mysql -u{shlex.quote("root")} '
        f'-p{shlex.quote(env["MYSQL_ROOT_PASSWORD"])} '
        f'{shlex.quote(env.get("MYSQL_DATABASE", "taskflow"))}'
    )
    with open(sqlfile) as f:
        cp = subprocess.run(
            ["docker", "compose", "exec", "-T", "mysql", "sh", "-c", inner],
            cwd=str(ROOT),
            text=True,
            stdin=f,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            timeout=60,
        )
    if cp.returncode != 0:
        raise RuntimeError(f"install triggers failed: {cp.stderr.strip()}")
    log("triggers installed")


def build_benchmark(outbin: Path) -> Path:
    outbin.parent.mkdir(parents=True, exist_ok=True)
    env = dict(os.environ)
    env.update({"CGO_ENABLED": "0", "GOOS": "linux", "GOARCH": "arm64"})
    subprocess.run(
        ["go", "build", "-trimpath", "-o", str(outbin), "./scripts/benchmark"],
        cwd=str(ROOT),
        env=env,
        check=True,
    )
    outbin.chmod(0o755)
    log(f"benchmark binary: {outbin}")
    return outbin


def ensure_idle(env: dict[str, str], timeout: float = 240) -> None:
    deadline = time.time() + timeout
    while time.time() < deadline:
        n = int(sql_one(env, """
            SELECT COUNT(*) FROM tasks WHERE status IN ('pending', 'running')
        """))
        if n == 0:
            return
        log(f"waiting for {n} pending/running tasks")
        time.sleep(2)
    raise TimeoutError("tasks did not converge to terminal state")


def queue_depth() -> tuple[int, int, int]:
    try:
        cp = subprocess.run(
            [
                "docker",
                "compose",
                "exec",
                "-T",
                "rabbitmq",
                "rabbitmqctl",
                "-q",
                "list_queues",
                "messages",
                "messages_ready",
                "messages_unacknowledged",
                "consumers",
            ],
            cwd=str(ROOT),
            text=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            timeout=60,
        )
    except subprocess.TimeoutExpired:
        log("rabbitmqctl timeout; treating queue depth as unknown")
        return (-1, -1, -1)
    if cp.returncode != 0:
        return (-1, -1, -1)
    for line in cp.stdout.splitlines():
        parts = line.split("\t")
        if len(parts) == 4 and parts[0].isdigit():
            # columns: messages, messages_ready, messages_unacknowledged, consumers
            return int(parts[0]), int(parts[1]), int(parts[2])
    return (0, 0, 0)


def drain_pipeline(env: dict[str, str], timeout: float = 180) -> None:
    deadline = time.time() + timeout
    while time.time() < deadline:
        ensure_idle(env, timeout=max(30, deadline - time.time()))
        unpublished = int(sql_one(env, """
            SELECT COUNT(*) FROM outbox_events WHERE published_at IS NULL
        """))
        messages, ready, unacked = queue_depth()
        # messages == -1 表示查询失败/超时，不能当作“已清空”。
        if unpublished == 0 and messages == 0:
            return
        log(
            f"pipeline drain: unpublished_outbox={unpublished} "
            f"queue_messages={messages} ready={ready} unacked={unacked}"
        )
        time.sleep(2)
    raise TimeoutError("outbox/queue did not drain")


def scale_workers(n: int, env: dict[str, str]) -> None:
    log(f"scale workers -> {n}")
    ensure_idle(env)
    cp = compose(
        "up",
        "-d",
        "--scale",
        f"worker={n}",
        "--no-recreate",
        check=False,
    )
    if cp.returncode != 0:
        # 某些 Compose 版本不支持 --no-recreate；退化为普通 up。
        log(f"scale with --no-recreate failed, retrying: {cp.stderr.strip()}")
        compose("up", "-d", "--scale", f"worker={n}")

    deadline = time.time() + 120
    last = ""
    while time.time() < deadline:
        try:
            up = prom(env, 'sum(up{job="taskflow-worker"} == 1)')
            allup = prom(env, 'sum(up{job=~"taskflow-.*"} == 1)')
        except Exception as exc:  # noqa: BLE001
            last = f"prometheus query error: {exc}"
            time.sleep(2)
            continue
        last = f"worker_up={up:g} all_up={allup:g}"
        if int(up) == n and int(allup) >= n + 2:
            time.sleep(3)
            log(f"workers ready: {last}")
            return
        time.sleep(2)
    raise TimeoutError(f"Prometheus did not discover {n} workers: {last}")


# ---------------------------------------------------------------------------
# 资源采样
# ---------------------------------------------------------------------------


class ResourceSampler(threading.Thread):
    """在压测期间采样 Docker / MySQL / RabbitMQ 资源指标。"""

    def __init__(self, env: dict[str, str], outdir: Path):
        super().__init__(daemon=True)
        self.env = env
        self.outdir = outdir
        self.stop_event = threading.Event()
        self.lock = threading.Lock()
        self.rows: list[dict] = []
        self.mysql_rows: list[dict] = []
        self.rabbit_rows: list[dict] = []
        self.errors: list[str] = []

    def stop(self):
        self.stop_event.set()
        self.join(timeout=30)

    def run(self):
        cycle = 0
        while not self.stop_event.is_set():
            ts = iso_now()
            try:
                self._docker(ts)
            except Exception as exc:  # noqa: BLE001
                self._err(f"docker stats: {exc}")

            if cycle % 2 == 0:
                try:
                    self._mysql(ts)
                except Exception as exc:  # noqa: BLE001
                    self._err(f"mysql: {exc}")

            if cycle % 3 == 0:
                try:
                    self._rabbit(ts)
                except Exception as exc:  # noqa: BLE001
                    self._err(f"rabbitmq: {exc}")

            cycle += 1
            self.stop_event.wait(2)

    def _docker(self, ts: str):
        cp = subprocess.run(
            [
                "docker",
                "stats",
                "--no-stream",
                "--format",
                "{{.Name}}|{{.CPUPerc}}|{{.MemUsage}}",
            ],
            text=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            timeout=20,
        )
        if cp.returncode != 0:
            raise RuntimeError(cp.stderr.strip())

        for line in cp.stdout.splitlines():
            parts = line.split("|")
            if len(parts) != 3:
                continue
            name, cpu, mem = parts
            if not (name.startswith("taskflow-stack-") or name.startswith("taskflow-bench-")):
                continue

            cpu_pct = None
            try:
                cpu_pct = float(cpu.strip().rstrip("%"))
            except ValueError:
                pass

            used_mb = None
            m = re.match(r"([\d.]+)\s*([KMG]iB)", mem.strip())
            if m:
                value = float(m.group(1))
                unit = m.group(2)
                factor = {"KiB": 1 / 1024, "MiB": 1, "GiB": 1024}[unit]
                used_mb = value * factor

            with self.lock:
                self.rows.append(
                    {
                        "ts": ts,
                        "container": name,
                        "cpu_pct": cpu_pct,
                        "mem_mb": used_mb,
                        "mem_raw": mem.strip(),
                    }
                )

    def _mysql(self, ts: str):
        # Com_select / Com_insert 不在 performance_schema.global_status 中，
        # 使用 SHOW GLOBAL STATUS（普通应用账号即可读取）。
        statement = """
            SHOW GLOBAL STATUS WHERE Variable_name IN (
              'Threads_connected', 'Threads_running', 'Queries',
              'Com_select', 'Com_insert', 'Innodb_row_lock_waits'
            )
        """
        rows = sql(self.env, statement)
        values = {r[0]: r[1] for r in rows if len(r) >= 2}
        required = (
            "Threads_connected",
            "Threads_running",
            "Queries",
            "Com_select",
            "Com_insert",
            "Innodb_row_lock_waits",
        )
        missing = [k for k in required if k not in values]
        if missing:
            raise RuntimeError(f"missing mysql status variables: {missing}")

        with self.lock:
            self.mysql_rows.append(
                {
                    "ts": ts,
                    "threads_connected": int(values["Threads_connected"]),
                    "threads_running": int(values["Threads_running"]),
                    "queries": int(values["Queries"]),
                    "com_select": int(values["Com_select"]),
                    "com_insert": int(values["Com_insert"]),
                    "innodb_row_lock_waits": int(values["Innodb_row_lock_waits"]),
                    # 近似值：Threads_connected 包含所有数据库会话。
                    "processlist": int(values["Threads_connected"]),
                }
            )

    def _rabbit(self, ts: str):
        cp = subprocess.run(
            [
                "docker",
                "compose",
                "exec",
                "-T",
                "rabbitmq",
                "rabbitmqctl",
                "-q",
                "list_queues",
                "name",
                "messages",
                "messages_ready",
                "messages_unacknowledged",
                "consumers",
            ],
            cwd=str(ROOT),
            text=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            timeout=30,
        )
        if cp.returncode != 0:
            raise RuntimeError(cp.stderr.strip())
        for line in cp.stdout.splitlines():
            parts = line.split("\t")
            if len(parts) != 5:
                continue
            name = parts[0]
            if name != "taskflow.tasks":
                continue
            with self.lock:
                self.rabbit_rows.append(
                    {
                        "ts": ts,
                        "queue": name,
                        "messages": int(parts[1]),
                        "ready": int(parts[2]),
                        "unacked": int(parts[3]),
                        "consumers": int(parts[4]),
                    }
                )

    def _err(self, msg: str):
        with self.lock:
            self.errors.append(f"{iso_now()} {msg}")


def aggregate_resources(sampler: ResourceSampler, summary: dict) -> dict:
    start = parse_ts(summary["submission"].get("first_sent_at")) or parse_ts(
        summary.get("started_at")
    )
    end = parse_ts(summary["completion"].get("last_finished_at")) or parse_ts(
        summary.get("ended_at")
    )
    if not start or not end:
        return {}
    # 客户端结束时有 7s 的 Prometheus settle，这里只保留完成后的短暂余量，
    # 避免把空闲等待计入 CPU 均值。
    end_padded = end + dt.timedelta(seconds=3)

    def in_window(ts: str) -> bool:
        t = parse_ts(ts)
        return bool(t and start <= t <= end_padded)

    rows = [r for r in sampler.rows if in_window(r["ts"])]
    mysql_rows = [r for r in sampler.mysql_rows if in_window(r["ts"])]
    rabbit_rows = [r for r in sampler.rabbit_rows if in_window(r["ts"])]

    by_container: dict[str, list[dict]] = {}
    for r in rows:
        by_container.setdefault(r["container"], []).append(r)

    containers = {}
    for name, items in by_container.items():
        cpus = [x["cpu_pct"] for x in items if x["cpu_pct"] is not None]
        mems = [x["mem_mb"] for x in items if x["mem_mb"] is not None]
        containers[name] = {
            "samples": len(items),
            "cpu_avg_pct": round(sum(cpus) / len(cpus), 3) if cpus else None,
            "cpu_max_pct": round(max(cpus), 3) if cpus else None,
            "mem_max_mb": round(max(mems), 1) if mems else None,
        }

    workers = {
        name: stats
        for name, stats in containers.items()
        if name.startswith("taskflow-stack-worker-")
    }

    # 按采样时间聚合所有 Worker 的 CPU，得到整组 Worker 的峰值/均值。
    worker_by_ts: dict[str, float] = {}
    for r in rows:
        if not r["container"].startswith("taskflow-stack-worker-"):
            continue
        if r["cpu_pct"] is None:
            continue
        worker_by_ts[r["ts"]] = worker_by_ts.get(r["ts"], 0.0) + r["cpu_pct"]

    worker_cpu_values = list(worker_by_ts.values())

    mysql_stats = {}
    if mysql_rows:
        first, last = mysql_rows[0], mysql_rows[-1]
        seconds = max(
            (parse_ts(last["ts"]) - parse_ts(first["ts"])).total_seconds(), 1
        )
        mysql_stats = {
            "samples": len(mysql_rows),
            "threads_connected_max": max(r["threads_connected"] for r in mysql_rows),
            "threads_running_max": max(r["threads_running"] for r in mysql_rows),
            "processlist_max": max(r["processlist"] for r in mysql_rows),
            "queries_total": last["queries"] - first["queries"],
            "queries_per_sec": round((last["queries"] - first["queries"]) / seconds, 1),
            "com_insert_total": last["com_insert"] - first["com_insert"],
            "com_insert_per_sec": round(
                (last["com_insert"] - first["com_insert"]) / seconds, 1
            ),
            "innodb_row_lock_waits": last["innodb_row_lock_waits"]
            - first["innodb_row_lock_waits"],
        }

    rabbit_stats = {}
    if rabbit_rows:
        rabbit_stats = {
            "samples": len(rabbit_rows),
            "messages_max": max(r["messages"] for r in rabbit_rows),
            "ready_max": max(r["ready"] for r in rabbit_rows),
            "unacked_max": max(r["unacked"] for r in rabbit_rows),
            "consumers_min": min(r["consumers"] for r in rabbit_rows),
            "consumers_max": max(r["consumers"] for r in rabbit_rows),
        }

    return {
        "window": {"start": start.isoformat(), "end": end_padded.isoformat()},
        "containers": containers,
        "workers": workers,
        "worker_cpu_avg_pct": round(sum(worker_cpu_values) / len(worker_cpu_values), 3)
        if worker_cpu_values
        else None,
        "worker_cpu_max_pct": round(max(worker_cpu_values), 3)
        if worker_cpu_values
        else None,
        "mysql": mysql_stats,
        "rabbitmq": rabbit_stats,
        "sampler_errors": sampler.errors[:20],
    }


# ---------------------------------------------------------------------------
# 单组实验
# ---------------------------------------------------------------------------


def run_client(
    env: dict[str, str],
    binary_dir: Path,
    outdir: Path,
    *,
    run_id: str,
    workers: int,
    task_type: str,
    description: str,
    tasks: int,
    rate: float,
    concurrency: int,
    timeout: str,
    end_settle: str,
    skip_metrics: bool = False,
    extra: list[str] | None = None,
) -> dict:
    outdir.mkdir(parents=True, exist_ok=True)
    name = "taskflow-bench-" + re.sub(r"[^a-z0-9_.-]", "-", run_id.lower())[:40]
    cmd = [
        "docker",
        "run",
        "--rm",
        "--name",
        name,
        "--network",
        NETWORK,
        "--user",
        f"{os.getuid()}:{os.getgid()}",
        "--cpus",
        "2",
        "--memory",
        "1g",
        "-v",
        f"{binary_dir.resolve()}:/bench:ro",
        "-v",
        f"{outdir.resolve()}:/out",
        "--entrypoint",
        f"/bench/{BENCH_BIN_NAME}",
        IMAGE,
        "-api",
        "http://api:8081",
        "-mysql-host",
        "mysql",
        "-mysql-port",
        "3306",
        "-mysql-user",
        env["MYSQL_USER"],
        "-mysql-password",
        env["MYSQL_PASSWORD"],
        "-mysql-db",
        env.get("MYSQL_DATABASE", "taskflow"),
        "-run-id",
        run_id,
        "-workers",
        str(workers),
        "-task-type",
        task_type,
        "-description",
        description,
        "-tasks",
        str(tasks),
        "-rate",
        str(rate),
        "-submit-concurrency",
        str(concurrency),
        "-timeout",
        timeout,
        "-end-settle",
        end_settle,
        "-out-dir",
        "/out",
    ]
    if skip_metrics:
        cmd.append("-skip-metrics")
    if extra:
        cmd.extend(extra)

    started = iso_now()
    cp = subprocess.run(
        cmd,
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        timeout=900,
    )
    ended = iso_now()

    (outdir / "client_stdout.json").write_text(cp.stdout)
    (outdir / "client_stderr.log").write_text(cp.stderr)

    if cp.returncode != 0:
        raise RuntimeError(
            f"benchmark client exited {cp.returncode}:\n{cp.stderr[-4000:]}"
        )

    summary = json.loads(cp.stdout)
    summary["orchestrator_started_at"] = started
    summary["orchestrator_ended_at"] = ended
    return summary


def warmup(
    env, binary_dir: Path, run_dir: Path, *, workers: int, task_type: str, desc: str
) -> None:
    log(f"warmup: {task_type} x30 @ 20/s")
    run_client(
        env,
        binary_dir,
        run_dir / "warmup",
        run_id=f"warmup-{workers}w-{task_type}-{time.time_ns()}",
        workers=workers,
        task_type=task_type,
        description=desc,
        tasks=30,
        rate=20,
        concurrency=16,
        timeout="3m",
        end_settle="0s",
        skip_metrics=True,
    )


def execute_run(
    env: dict[str, str],
    binary_dir: Path,
    phase: str,
    run_dir: Path,
    *,
    name: str,
    workers: int,
    task_type: str,
    description: str,
    tasks: int,
    rate: float,
    concurrency: int = 64,
) -> dict:
    log("=" * 78)
    log(f"RUN {name}: workers={workers} type={task_type} desc={description} "
        f"tasks={tasks} rate={rate}/s")

    scale_workers(workers, env)
    drain_pipeline(env)
    warmup(env, binary_dir, run_dir, workers=workers, task_type=task_type, desc=description)
    drain_pipeline(env)

    # 等待 Prometheus 至少抓取一次 warmup 之后的序列。
    time.sleep(10)

    sampler = ResourceSampler(env, run_dir)
    sampler.start()

    try:
        summary = run_client(
            env,
            binary_dir,
            run_dir,
            # Idempotency-Key 不能在不同实验轮次复用，否则会命中旧任务，
            # 测到的将不是本轮新提交的任务。这里给每次执行加唯一后缀。
            run_id=f"{name}-{int(time.time() * 1000)}",
            workers=workers,
            task_type=task_type,
            description=description,
            tasks=tasks,
            rate=rate,
            concurrency=concurrency,
            timeout="10m" if task_type == "sleep" else "8m",
            end_settle="7s",
        )
    finally:
        sampler.stop()

    resources = aggregate_resources(sampler, summary)
    summary["phase"] = phase
    summary["name"] = name
    summary["resources"] = resources

    (run_dir / "summary.json").write_text(json.dumps(summary, indent=2, ensure_ascii=False))
    (run_dir / "resources_samples.json").write_text(
        json.dumps(
            {
                "docker": sampler.rows,
                "mysql": sampler.mysql_rows,
                "rabbitmq": sampler.rabbit_rows,
                "errors": sampler.errors,
            },
            indent=2,
        )
    )

    log(
        "result: completed=%d failed=%d tps=%.2f e2e_p95=%.1fms exec_p95=%.1fms "
        "http_201=%d errors=%d"
        % (
            summary["completion"]["completed"],
            summary["completion"]["failed"],
            summary["completion"]["throughput_tps"],
            summary["end_to_end"]["p95_ms"],
            summary["executor_prometheus"]["p95_ms"],
            summary["submission"]["http_201"],
            summary["submission"]["http_errors"] + summary["submission"]["errors"],
        )
    )

    drain_pipeline(env)
    return summary


# ---------------------------------------------------------------------------
# 汇总输出
# ---------------------------------------------------------------------------


def load_summaries(outroot: Path) -> list[dict]:
    out = []
    for path in sorted(outroot.glob("runs/*/summary.json")):
        if path.parent.name.endswith("-warmup"):
            continue
        try:
            data = json.loads(path.read_text())
        except Exception:
            continue
        if data.get("name"):
            out.append(data)
    return out


def write_summary_csv(outroot: Path, summaries: list[dict]) -> None:
    path = outroot / "results.csv"
    columns = [
        "name", "phase", "task_type", "description", "workers", "offered_rate",
        "tasks_target", "http_201", "submit_errors", "actual_offered_rps",
        "completed", "failed", "completion_tps", "completion_tps_p50",
        "completion_tps_p95", "completion_duration_sec",
        "e2e_p50_ms", "e2e_p95_ms", "e2e_p99_ms",
        "queue_p50_ms", "queue_p95_ms",
        "exec_obs_p50_ms", "exec_obs_p95_ms",
        "exec_prom_p50_ms", "exec_prom_p95_ms", "exec_prom_p99_ms",
        "tasks_with_retry", "prom_retries",
        "worker_cpu_avg_pct", "worker_cpu_max_pct",
        "api_cpu_avg_pct", "api_cpu_max_pct",
        "mysql_cpu_avg_pct", "mysql_cpu_max_pct",
        "mysql_conn_max", "mysql_running_max", "mysql_queries_per_sec",
        "rabbit_cpu_avg_pct", "rabbit_ready_max", "rabbit_unacked_max",
        "active_tasks_max", "worker_targets_up", "all_targets_up",
    ]

    with path.open("w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=columns)
        w.writeheader()
        for s in summaries:
            res = s.get("resources") or {}
            containers = res.get("containers") or {}
            api = containers.get("taskflow-stack-api-1", {})
            mysql = containers.get("taskflow-stack-mysql-1", {})
            rabbit = containers.get("taskflow-stack-rabbitmq-1", {})
            row = {
                "name": s.get("name"),
                "phase": s.get("phase"),
                "task_type": s.get("task_type"),
                "description": s.get("description"),
                "workers": s.get("workers"),
                "offered_rate": s.get("offered_rate"),
                "tasks_target": s.get("tasks_target"),
                "http_201": s["submission"]["http_201"],
                "submit_errors": s["submission"]["http_errors"] + s["submission"]["errors"],
                "actual_offered_rps": round(s["submission"]["actual_offered_rps"], 2),
                "completed": s["completion"]["completed"],
                "failed": s["completion"]["failed"],
                "completion_tps": round(s["completion"]["throughput_tps"], 3),
                "completion_tps_p50": round(
                    s["completion"].get("throughput_tps_p50", 0), 3
                ),
                "completion_tps_p95": round(
                    s["completion"].get("throughput_tps_p95", 0), 3
                ),
                "completion_duration_sec": round(s["completion"]["duration_sec"], 3),
                "e2e_p50_ms": round(s["end_to_end"]["p50_ms"], 1),
                "e2e_p95_ms": round(s["end_to_end"]["p95_ms"], 1),
                "e2e_p99_ms": round(s["end_to_end"]["p99_ms"], 1),
                "queue_p50_ms": round(s["queue_wait"]["p50_ms"], 1),
                "queue_p95_ms": round(s["queue_wait"]["p95_ms"], 1),
                "exec_obs_p50_ms": round(s["executor_observed"]["p50_ms"], 1),
                "exec_obs_p95_ms": round(s["executor_observed"]["p95_ms"], 1),
                "exec_prom_p50_ms": round(s["executor_prometheus"]["p50_ms"], 1),
                "exec_prom_p95_ms": round(s["executor_prometheus"]["p95_ms"], 1),
                "exec_prom_p99_ms": round(s["executor_prometheus"]["p99_ms"], 1),
                "tasks_with_retry": s["completion"]["tasks_with_retry"],
                "prom_retries": round(s["prometheus_delta"]["retries"], 1),
                "worker_cpu_avg_pct": res.get("worker_cpu_avg_pct"),
                "worker_cpu_max_pct": res.get("worker_cpu_max_pct"),
                "api_cpu_avg_pct": api.get("cpu_avg_pct"),
                "api_cpu_max_pct": api.get("cpu_max_pct"),
                "mysql_cpu_avg_pct": mysql.get("cpu_avg_pct"),
                "mysql_cpu_max_pct": mysql.get("cpu_max_pct"),
                "mysql_conn_max": (res.get("mysql") or {}).get("threads_connected_max"),
                "mysql_running_max": (res.get("mysql") or {}).get("threads_running_max"),
                "mysql_queries_per_sec": (res.get("mysql") or {}).get("queries_per_sec"),
                "rabbit_cpu_avg_pct": rabbit.get("cpu_avg_pct"),
                "rabbit_ready_max": (res.get("rabbitmq") or {}).get("ready_max"),
                "rabbit_unacked_max": (res.get("rabbitmq") or {}).get("unacked_max"),
                "active_tasks_max": s.get("active_tasks_max"),
                "worker_targets_up": s["prometheus_delta"]["worker_targets_up_start"],
                "all_targets_up": s["prometheus_delta"]["all_targets_up_start"],
            }
            w.writerow(row)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--phase", choices=["all", "ramp", "matrix"], default="all")
    parser.add_argument("--out", default=None, help="output root (default: timestamped)")
    parser.add_argument("--only", default=None, help="run only names matching regex")
    args = parser.parse_args()

    env = load_env()
    check_host_processes()

    services = stack_services()
    required = {"mysql", "rabbitmq", "api", "worker", "scheduler", "prometheus"}
    missing = required - set(services)
    if missing:
        raise SystemExit(f"compose services not running: {sorted(missing)}")

    install_triggers(env)

    stamp = dt.datetime.now().strftime("%Y%m%d-%H%M%S")
    outroot = (
        Path(args.out).expanduser().resolve()
        if args.out
        else (ROOT / "bench-results" / stamp).resolve()
    )
    outroot.mkdir(parents=True, exist_ok=True)
    (outroot / "runs").mkdir(exist_ok=True)
    binary_dir = outroot / "bin"
    build_benchmark(binary_dir / BENCH_BIN_NAME)

    manifest = {
        "started_at": iso_now(),
        "host": {
            "uname": os.uname().machine,
            "cpus": os.cpu_count(),
        },
        "docker": {
            "network": NETWORK,
            "image": IMAGE,
        },
        "params": {
            "tasks_per_run": 1000,
            "prime_description": "100000",
            "sleep_description": "2",
            "submit_concurrency": 64,
        },
        "runs": [],
    }

    (outroot / "manifest.json").write_text(json.dumps(manifest, indent=2))

    runs: list[dict] = []

    if args.phase in ("all", "ramp"):
        for rate in (50, 100, 150, 200, 300):
            runs.append(
                dict(
                    name=f"ramp-prime-3w-{rate}rps",
                    phase="ramp",
                    workers=3,
                    task_type="prime-count",
                    description="100000",
                    rate=float(rate),
                )
            )
        for rate in (10, 20, 30, 50):
            runs.append(
                dict(
                    name=f"ramp-sleep-3w-{rate}rps",
                    phase="ramp",
                    workers=3,
                    task_type="sleep",
                    description="2",
                    rate=float(rate),
                )
            )

    if args.phase in ("all", "matrix"):
        for workers in (1, 2, 3, 5):
            runs.append(
                dict(
                    name=f"matrix-prime-{workers}w-200rps",
                    phase="matrix",
                    workers=workers,
                    task_type="prime-count",
                    description="100000",
                    rate=200.0,
                )
            )
        for workers in (1, 2, 3, 5):
            runs.append(
                dict(
                    name=f"matrix-sleep-{workers}w-50rps",
                    phase="matrix",
                    workers=workers,
                    task_type="sleep",
                    description="2",
                    rate=50.0,
                )
            )

    if args.only:
        rx = re.compile(args.only)
        runs = [r for r in runs if rx.search(r["name"])]

    log(f"planned runs: {len(runs)}")

    results_ok = 0
    for idx, spec in enumerate(runs, 1):
        run_dir = outroot / "runs" / spec["name"]
        run_dir.mkdir(parents=True, exist_ok=True)
        log(f"progress {idx}/{len(runs)}")
        started = iso_now()
        try:
            summary = execute_run(
                env,
                binary_dir,
                spec["phase"],
                run_dir,
                name=spec["name"],
                workers=spec["workers"],
                task_type=spec["task_type"],
                description=spec["description"],
                tasks=1000,
                rate=spec["rate"],
                concurrency=64,
            )
            results_ok += 1
        except Exception as exc:  # noqa: BLE001
            log(f"RUN FAILED {spec['name']}: {exc}")
            (run_dir / "error.json").write_text(
                json.dumps({"name": spec["name"], "error": str(exc), "at": iso_now()}, indent=2)
            )
        manifest["runs"].append(
            {
                **spec,
                "started_at": started,
                "ended_at": iso_now(),
            }
        )

    manifest["ended_at"] = iso_now()
    (outroot / "manifest.json").write_text(json.dumps(manifest, indent=2))

    summaries = load_summaries(outroot)
    write_summary_csv(outroot, summaries)
    write_report(outroot, summaries, manifest)

    log(f"finished {results_ok}/{len(runs)} runs")
    log(f"results: {outroot}")
    log("NOTE: compose 中新增了 bench_task_transitions 表与两个触发器；"
        "不会删除任何数据卷。")


def write_report(outroot: Path, summaries: list[dict], manifest: dict) -> None:
    """生成一个数据表式的初步 Markdown 报告；分析结论人工根据数据补充。"""
    lines = [
        "# TaskFlow 第一轮性能基准（原始数据）",
        "",
        f"- 开始：{manifest['started_at']}",
        f"- 结束：{manifest.get('ended_at')}",
        f"- 每组任务数：1000",
        f"- 短任务：prime-count description=100000",
        f"- 长任务：sleep description=2（2 秒）",
        "",
        "| run | workers | offered/s | completed | TPS | E2E p50/p95/p99 (ms) | Exec P50/P95/P99 (ms) | retries |",
        "|---|---:|---:|---:|---:|---|---|---:|",
    ]
    for s in sorted(summaries, key=lambda x: (x.get("phase", ""), x.get("name", ""))):
        e = s["end_to_end"]
        x = s["executor_prometheus"]
        lines.append(
            "| {name} | {w} | {rate:g} | {done} | {tps:.2f} | "
            "{ep50:.1f}/{ep95:.1f}/{ep99:.1f} | {xp50:.1f}/{xp95:.1f}/{xp99:.1f} | {retry} |".format(
                name=s.get("name"),
                w=s.get("workers"),
                rate=s.get("offered_rate", 0),
                done=s["completion"]["completed"],
                tps=s["completion"]["throughput_tps"],
                ep50=e["p50_ms"],
                ep95=e["p95_ms"],
                ep99=e["p99_ms"],
                xp50=x["p50_ms"],
                xp95=x["p95_ms"],
                xp99=x["p99_ms"],
                retry=s["completion"]["tasks_with_retry"],
            )
        )

    lines += [
        "",
        "原始数据文件：",
        "- `results.csv`：所有组的关键指标汇总。",
        "- `runs/<run>/summary.json`：客户端完整输出（含 Prometheus 原始快照时间）。",
        "- `runs/<run>/tasks.csv`：逐任务 ID、状态、创建/开始/完成时间与延迟。",
        "- `runs/<run>/resources_samples.json`：Docker/MySQL/RabbitMQ 原始采样。",
        "- `runs/<run>/client_stderr.log`：客户端运行日志。",
        "",
        "注意：`bench_task_transitions` 与触发器是为本次实验增加的观测设施，"
        "不改变 TaskFlow 调度逻辑；没有删除任何数据卷或既有任务数据。",
    ]

    (outroot / "REPORT_DRAFT.md").write_text("\n".join(lines) + "\n")


if __name__ == "__main__":
    main()
