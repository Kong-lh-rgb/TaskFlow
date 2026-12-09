#!/usr/bin/env python3
"""TaskFlow remote GPT Researcher execution node (gRPC, V2).

The node is a long-lived gRPC server. It accepts stable execution IDs,
persists each job's state on disk, runs GPT Researcher in a separate Python
process via the existing research_runner.py, and exposes Submit/Get/Cancel.

The node never resumes a GPT Researcher job after its own restart. Jobs that
were queued/running at restart are marked failed; the Go side must not treat
that as a completed research result.
"""

from __future__ import annotations

import hashlib
import json
import logging
import os
import re
import signal
import subprocess
import sys
import tempfile
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from pathlib import Path
from queue import Queue

BASE = Path(__file__).resolve().parent
sys.path.insert(0, str(BASE / "pb"))

import grpc  # noqa: E402
import research_node_pb2 as pb  # noqa: E402
import research_node_pb2_grpc as pb_grpc  # noqa: E402

LOG = logging.getLogger("research-node")

EXECUTION_ID_RE = re.compile(r"^[A-Za-z0-9._-]{1,64}$")
ALLOWED_REPORT_TYPES = {
    "research_report",
    "detailed_report",
    "resource_report",
    "outline_report",
    "subtopic_report",
}
TERMINAL = {"completed", "failed", "canceled"}


class CapacityError(Exception):
    pass


class NotFoundError(Exception):
    pass


class ConflictError(Exception):
    pass


@dataclass
class Job:
    execution_id: str
    task_id: int
    query: str
    report_type: str
    request_hash: str
    status: str = "queued"
    stage: str = "queued"
    report_path: str = ""
    report_sha256: str = ""
    report_bytes: int = 0
    error: str = ""
    created_at: float = field(default_factory=time.time)
    updated_at: float = field(default_factory=time.time)
    cancel_event: threading.Event = field(
        default_factory=threading.Event, repr=False, compare=False
    )

    def state_dict(self) -> dict:
        # dataclasses.asdict deep-copies values; threading.Event is not
        # picklable, so build the JSON state explicitly.
        return {
            "execution_id": self.execution_id,
            "task_id": self.task_id,
            "query": self.query,
            "report_type": self.report_type,
            "request_hash": self.request_hash,
            "status": self.status,
            "stage": self.stage,
            "report_path": self.report_path,
            "report_sha256": self.report_sha256,
            "report_bytes": self.report_bytes,
            "error": self.error,
            "created_at": self.created_at,
            "updated_at": self.updated_at,
        }


def status_from_dict(value: str) -> str:
    return value if value in {
        "queued", "running", "completed", "failed", "canceled"
    } else "unknown"


def pb_status(value: str) -> pb.JobStatus:
    return {
        "queued": pb.JOB_STATUS_QUEUED,
        "running": pb.JOB_STATUS_RUNNING,
        "completed": pb.JOB_STATUS_COMPLETED,
        "failed": pb.JOB_STATUS_FAILED,
        "canceled": pb.JOB_STATUS_CANCELED,
    }.get(value, pb.JOB_STATUS_UNKNOWN)


class Config:
    def __init__(self) -> None:
        self.listen = os.environ.get("RESEARCH_NODE_LISTEN", "0.0.0.0:50051")
        self.report_dir = Path(
            os.environ.get("RESEARCH_REPORT_DIR", "/reports")
        ).resolve()
        self.state_dir = Path(
            os.environ.get("RESEARCH_STATE_DIR", "/var/lib/research-node/state")
        ).resolve()
        self.runner = os.environ.get(
            "RESEARCH_RUNNER_PATH", "/app/scripts/research_runner.py"
        )
        self.mock_runner = os.environ.get(
            "RESEARCH_MOCK_RUNNER_PATH",
            "/app/scripts/mock_research_runner.py",
        )
        self.python_bin = os.environ.get("RESEARCH_PYTHON_BIN", sys.executable)
        self.agent_mode = os.environ.get("AGENT_MODE", "gpt").lower()
        self.max_concurrent = int(os.environ.get("MAX_CONCURRENT", "2"))
        self.max_queued = int(os.environ.get("MAX_QUEUED", "8"))
        self.job_timeout = int(os.environ.get("JOB_TIMEOUT_SECONDS", "900"))
        self.cancel_grace = int(os.environ.get("CANCEL_GRACE_SECONDS", "5"))
        self.grpc_workers = int(os.environ.get("GRPC_MAX_WORKERS", "32"))
        self.work_dir = os.environ.get("RESEARCH_WORK_DIR", "/app")

        if self.max_concurrent <= 0 or self.max_queued < 0:
            raise ValueError("invalid capacity configuration")


class JobManager:
    def __init__(self, cfg: Config) -> None:
        self.cfg = cfg
        self.lock = threading.RLock()
        self.jobs: dict[str, Job] = {}
        self.queue: Queue[Job] = Queue()
        self.stop_event = threading.Event()
        self.workers: list[threading.Thread] = []

        self.cfg.report_dir.mkdir(parents=True, exist_ok=True)
        self.cfg.state_dir.mkdir(parents=True, exist_ok=True)
        self._load_state()

    def start(self) -> None:
        for i in range(self.cfg.max_concurrent):
            thread = threading.Thread(
                target=self._worker_loop,
                name=f"job-worker-{i + 1}",
                daemon=True,
            )
            thread.start()
            self.workers.append(thread)

    def stop(self) -> None:
        self.stop_event.set()
        for _ in self.workers:
            self.queue.put(None)  # type: ignore[arg-type]

    # ---------------- persistence ----------------

    def _state_path(self, execution_id: str) -> Path:
        return self.cfg.state_dir / f"{execution_id}.json"

    def _persist(self, job: Job) -> None:
        path = self._state_path(job.execution_id)
        fd, tmp = tempfile.mkstemp(
            prefix=f".{job.execution_id}.tmp.",
            dir=str(path.parent),
        )
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as f:
                json.dump(job.state_dict(), f, ensure_ascii=False)
                f.write("\n")
                f.flush()
                os.fsync(f.fileno())
            os.chmod(tmp, 0o600)
            os.replace(tmp, path)
        except BaseException:
            try:
                os.unlink(tmp)
            except FileNotFoundError:
                pass
            raise

    def _load_state(self) -> None:
        for path in sorted(self.cfg.state_dir.glob("*.json")):
            try:
                data = json.loads(path.read_text(encoding="utf-8"))
                job = Job(
                    execution_id=data["execution_id"],
                    task_id=int(data["task_id"]),
                    query=str(data["query"]),
                    report_type=str(data["report_type"]),
                    request_hash=str(data["request_hash"]),
                    status=status_from_dict(str(data.get("status", "failed"))),
                    stage=str(data.get("stage", "")),
                    report_path=str(data.get("report_path", "")),
                    report_sha256=str(data.get("report_sha256", "")),
                    report_bytes=int(data.get("report_bytes", 0)),
                    error=str(data.get("error", "")),
                    created_at=float(data.get("created_at", time.time())),
                    updated_at=float(data.get("updated_at", time.time())),
                )
            except Exception as exc:  # noqa: BLE001
                LOG.error("cannot load state %s: %s", path, exc)
                continue

            if job.status in {"queued", "running"}:
                # GPT Researcher has no mid-run checkpoint. A node restart
                # must not pretend to resume or start a second job.
                job.status = "failed"
                job.stage = "node_restart"
                job.error = (
                    "execution node restarted; running GPT Researcher job "
                    "is not resumable"
                )
                job.updated_at = time.time()
                self._persist(job)
                LOG.warning(
                    "marked job %s failed after node restart",
                    job.execution_id,
                )

            self.jobs[job.execution_id] = job

    # ---------------- API operations ----------------

    def submit(self, execution_id: str, task_id: int, query: str, report_type: str) -> Job:
        self._validate_submit(execution_id, task_id, query, report_type)
        request_hash = hashlib.sha256(
            f"{task_id}\0{query}\0{report_type}".encode("utf-8")
        ).hexdigest()

        with self.lock:
            existing = self.jobs.get(execution_id)
            if existing is not None:
                if (
                    existing.task_id != task_id
                    or existing.query != query
                    or existing.report_type != report_type
                    or existing.request_hash != request_hash
                ):
                    raise ConflictError(
                        "execution_id already exists with different parameters"
                    )
                return existing

            active = sum(
                1 for job in self.jobs.values()
                if job.status in {"queued", "running"}
            )
            if active >= self.cfg.max_concurrent + self.cfg.max_queued:
                raise CapacityError(
                    f"capacity exhausted (running+queued={active}, "
                    f"max_concurrent={self.cfg.max_concurrent}, "
                    f"max_queued={self.cfg.max_queued})"
                )

            job = Job(
                execution_id=execution_id,
                task_id=task_id,
                query=query,
                report_type=report_type,
                request_hash=request_hash,
            )
            self.jobs[execution_id] = job
            self._persist(job)
            self.queue.put(job)
            return job

    def get(self, execution_id: str) -> Job:
        with self.lock:
            job = self.jobs.get(execution_id)
            if job is None:
                raise NotFoundError(execution_id)
            return job

    def cancel(self, execution_id: str, reason: str) -> Job:
        with self.lock:
            job = self.jobs.get(execution_id)
            if job is None:
                raise NotFoundError(execution_id)

            if job.status in TERMINAL:
                return job

            job.cancel_event.set()
            job.status = "canceled"
            job.stage = "cancel_requested"
            job.error = reason or "cancel requested"
            job.updated_at = time.time()
            self._persist(job)
            LOG.info("cancel requested execution=%s reason=%s", execution_id, reason)
            return job

    # ---------------- execution ----------------

    def _worker_loop(self) -> None:
        while not self.stop_event.is_set():
            job = self.queue.get()
            try:
                if job is None:
                    return
                self._run(job)
            finally:
                self.queue.task_done()

    def _run(self, job: Job) -> None:
        with self.lock:
            if job.cancel_event.is_set() or job.status == "canceled":
                return
            job.status = "running"
            job.stage = "starting"
            job.updated_at = time.time()
            self._persist(job)

        report_rel = f"task-{job.task_id}-{job.execution_id}.md"
        report_path = self.cfg.report_dir / report_rel
        input_payload = json.dumps({
            "task_id": job.task_id,
            "attempt": 1,
            "query": job.query,
            "report_type": job.report_type,
            "report_path": str(report_path),
        }).encode("utf-8")

        runner = (
            self.cfg.mock_runner
            if self.cfg.agent_mode == "mock"
            else self.cfg.runner
        )
        env = os.environ.copy()
        env["PYTHONUNBUFFERED"] = "1"
        env["TASKFLOW_RESEARCH_REPORTS_DIR"] = str(self.cfg.report_dir)
        if os.environ.get("GPT_RESEARCHER_PATH"):
            env["GPT_RESEARCHER_PATH"] = os.environ["GPT_RESEARCHER_PATH"]

        stderr_path = self.cfg.state_dir / f"{job.execution_id}.stderr.log"
        last_error = ""
        stage_lock = threading.Lock()
        readers: list[threading.Thread] = []

        try:
            proc = subprocess.Popen(
                [self.cfg.python_bin, runner],
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                cwd=self.cfg.work_dir,
                env=env,
                start_new_session=True,
                text=True,
                bufsize=1,
            )
        except Exception as exc:  # noqa: BLE001
            self._finish(job, "failed", stage="spawn_failed", error=str(exc))
            return

        assert proc.stdin is not None
        try:
            proc.stdin.write(input_payload.decode("utf-8"))
            proc.stdin.close()
        except Exception:
            pass

        def read_stdout() -> None:
            nonlocal last_error
            assert proc.stdout is not None
            for line in proc.stdout:
                line = line.strip()
                if not line:
                    continue
                try:
                    event = json.loads(line)
                except json.JSONDecodeError:
                    LOG.warning(
                        "execution=%s non-JSON runner line: %s",
                        job.execution_id, line[:200],
                    )
                    continue

                if event.get("event") == "error":
                    last_error = str(event.get("message", ""))
                if event.get("event") == "stage":
                    stage = str(event.get("stage", ""))
                    if stage:
                        with stage_lock:
                            with self.lock:
                                if job.status not in TERMINAL:
                                    job.stage = stage
                                    job.updated_at = time.time()
                                    self._persist(job)

        def read_stderr() -> None:
            assert proc.stderr is not None
            try:
                with stderr_path.open("a", encoding="utf-8") as f:
                    for line in proc.stderr:
                        f.write(line)
                        f.flush()
            except Exception as exc:  # noqa: BLE001
                LOG.error("write stderr for %s: %s", job.execution_id, exc)

        for target in (read_stdout, read_stderr):
            thread = threading.Thread(target=target, daemon=True)
            thread.start()
            readers.append(thread)

        deadline = time.monotonic() + self.cfg.job_timeout
        timed_out = False

        while proc.poll() is None:
            if job.cancel_event.is_set():
                self._terminate(proc)
                break
            if time.monotonic() >= deadline:
                timed_out = True
                self._terminate(proc)
                break
            time.sleep(0.5)

        if proc.poll() is None:
            self._terminate(proc)

        for thread in readers:
            thread.join(timeout=3)

        if job.cancel_event.is_set():
            self._finish(job, "canceled", stage="canceled", error=job.error)
            return
        if timed_out:
            self._finish(
                job, "failed", stage="timeout",
                error=f"job timeout after {self.cfg.job_timeout}s",
            )
            return
        if proc.returncode != 0:
            self._finish(
                job, "failed", stage="runner_failed",
                error=last_error or self._stderr_tail(stderr_path),
            )
            return

        try:
            data = report_path.read_bytes()
            if not data:
                raise ValueError("runner produced an empty report")
        except Exception as exc:  # noqa: BLE001
            self._finish(job, "failed", stage="artifact_invalid", error=str(exc))
            return

        digest = hashlib.sha256(data).hexdigest()
        try:
            os.chmod(report_path, 0o644)
        except OSError:
            pass

        self._finish(
            job, "completed", stage="completed",
            report_path=report_rel,
            report_sha256=digest,
            report_bytes=len(data),
        )

    def _terminate(self, proc: subprocess.Popen) -> None:
        try:
            os.killpg(proc.pid, signal.SIGTERM)
        except ProcessLookupError:
            return
        try:
            proc.wait(timeout=self.cfg.cancel_grace)
            return
        except subprocess.TimeoutExpired:
            pass
        try:
            os.killpg(proc.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        try:
            proc.wait(timeout=2)
        except subprocess.TimeoutExpired:
            pass

    def _finish(
        self,
        job: Job,
        status: str,
        *,
        stage: str,
        error: str = "",
        report_path: str = "",
        report_sha256: str = "",
        report_bytes: int = 0,
    ) -> None:
        with self.lock:
            job.status = status
            job.stage = stage
            job.error = error
            job.report_path = report_path
            job.report_sha256 = report_sha256
            job.report_bytes = report_bytes
            job.updated_at = time.time()
            self._persist(job)
        LOG.info(
            "execution=%s status=%s stage=%s error=%s",
            job.execution_id, status, stage, error,
        )

    def _stderr_tail(self, path: Path) -> str:
        try:
            data = path.read_text(encoding="utf-8", errors="replace")
        except FileNotFoundError:
            return ""
        return data[-2000:]

    def _validate_submit(
        self,
        execution_id: str,
        task_id: int,
        query: str,
        report_type: str,
    ) -> None:
        if not EXECUTION_ID_RE.match(execution_id):
            raise ValueError("invalid execution_id")
        if task_id <= 0:
            raise ValueError("task_id must be positive")
        if not query or len(query) > 8000:
            raise ValueError("query must be 1..8000 characters")
        if report_type not in ALLOWED_REPORT_TYPES:
            raise ValueError("unsupported report_type")


class ResearchNodeService(pb_grpc.ResearchNodeServicer):
    def __init__(self, manager: JobManager) -> None:
        self.manager = manager

    def SubmitJob(self, request, context):  # noqa: N802
        try:
            job = self.manager.submit(
                request.execution_id,
                request.task_id,
                request.query,
                request.report_type,
            )
        except ConflictError as exc:
            context.abort(grpc.StatusCode.ALREADY_EXISTS, str(exc))
        except CapacityError as exc:
            context.abort(grpc.StatusCode.RESOURCE_EXHAUSTED, str(exc))
        except ValueError as exc:
            context.abort(grpc.StatusCode.INVALID_ARGUMENT, str(exc))

        return pb.SubmitJobResponse(
            execution_id=job.execution_id,
            status=pb_status(job.status),
            message=f"job {job.status}",
        )

    def GetJob(self, request, context):  # noqa: N802
        try:
            job = self.manager.get(request.execution_id)
        except NotFoundError:
            context.abort(grpc.StatusCode.NOT_FOUND, "execution not found")

        return pb.GetJobResponse(
            execution_id=job.execution_id,
            task_id=job.task_id,
            status=pb_status(job.status),
            report_path=job.report_path,
            report_sha256=job.report_sha256,
            report_bytes=job.report_bytes,
            error=job.error,
            stage=job.stage,
            created_at_unix_ms=int(job.created_at * 1000),
            updated_at_unix_ms=int(job.updated_at * 1000),
        )

    def CancelJob(self, request, context):  # noqa: N802
        try:
            job = self.manager.cancel(request.execution_id, request.reason)
        except NotFoundError:
            context.abort(grpc.StatusCode.NOT_FOUND, "execution not found")

        return pb.CancelJobResponse(
            execution_id=job.execution_id,
            status=pb_status(job.status),
            message=f"job {job.status}",
        )


def main() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    cfg = Config()
    manager = JobManager(cfg)
    manager.start()

    server = grpc.server(ThreadPoolExecutor(max_workers=cfg.grpc_workers))
    pb_grpc.add_ResearchNodeServicer_to_server(
        ResearchNodeService(manager), server,
    )
    bound = server.add_insecure_port(cfg.listen)
    if bound == 0:
        raise RuntimeError(f"cannot bind gRPC server to {cfg.listen}")

    server.start()
    LOG.info(
        "research node listening=%s report_dir=%s state_dir=%s "
        "max_concurrent=%d max_queued=%d agent_mode=%s",
        cfg.listen, cfg.report_dir, cfg.state_dir,
        cfg.max_concurrent, cfg.max_queued, cfg.agent_mode,
    )

    stop = threading.Event()

    def _shutdown(signum, _frame):  # noqa: ANN001
        LOG.info("signal %s received, stopping", signum)
        stop.set()

    signal.signal(signal.SIGTERM, _shutdown)
    signal.signal(signal.SIGINT, _shutdown)

    try:
        while not stop.wait(0.5):
            pass
    finally:
        server.stop(grace=5)
        manager.stop()
        LOG.info("research node stopped")


if __name__ == "__main__":
    main()
