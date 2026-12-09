#!/usr/bin/env python3
"""TaskFlow GPT Researcher V1 runner.

Reads one JSON job from stdin and writes JSONL events to stdout. The full
Markdown report is written to ``report_path`` via a same-directory temp file
and atomic replace; it is never written to stdout.

This runner only calls the public GPT Researcher SDK. It does not copy or
modify upstream agents. The upstream repository is supplied through
``GPT_RESEARCHER_PATH`` and keeps its own .env/configuration.

Usage (normally invoked by the Go worker):
    .venv/bin/python scripts/research_runner.py < job.json
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import os
import sys
import tempfile
import time
import traceback
from pathlib import Path


EVENT_OUT = None
ALLOWED_REPORT_TYPES = {
    "research_report",
    "detailed_report",
    "resource_report",
    "outline_report",
    "subtopic_report",
}


def setup_event_stream() -> None:
    """Keep a private fd for JSONL; redirect everything else to stderr."""
    global EVENT_OUT

    event_fd = os.dup(sys.stdout.fileno())
    os.dup2(sys.stderr.fileno(), sys.stdout.fileno())
    EVENT_OUT = os.fdopen(event_fd, "w", encoding="utf-8", buffering=1)
    logging.basicConfig(stream=sys.stderr, level=logging.INFO)


def emit(event: str, **fields) -> None:
    payload = {"event": event, "ts": time.time()}
    payload.update(fields)
    if EVENT_OUT is None:
        return
    EVENT_OUT.write(
        json.dumps(payload, ensure_ascii=False, default=str) + "\n"
    )
    EVENT_OUT.flush()


def atomic_write_report(path: Path, report: str) -> tuple[int, str]:
    path = path.expanduser().resolve()
    path.parent.mkdir(parents=True, exist_ok=True)

    data = report.encode("utf-8")
    digest = hashlib.sha256(data).hexdigest()

    fd, tmp_name = tempfile.mkstemp(
        prefix=f".{path.name}.tmp.",
        dir=str(path.parent),
    )
    try:
        with os.fdopen(fd, "wb") as f:
            f.write(data)
            f.flush()
            os.fsync(f.fileno())
        os.chmod(tmp_name, 0o644)
        os.replace(tmp_name, path)
    except BaseException:
        try:
            os.unlink(tmp_name)
        except FileNotFoundError:
            pass
        raise

    return len(data), digest


def load_job() -> dict:
    raw = sys.stdin.read()
    if not raw.strip():
        raise ValueError("stdin is empty")
    job = json.loads(raw)
    if not isinstance(job, dict):
        raise ValueError("stdin JSON must be an object")
    return job


def validate_job(job: dict) -> tuple[int, int, str, str, Path]:
    try:
        task_id = int(job["task_id"])
        attempt = int(job["attempt"])
        query = str(job["query"]).strip()
        report_type = str(job.get("report_type") or "research_report")
        report_path = Path(str(job["report_path"]))
    except (KeyError, TypeError, ValueError) as exc:
        raise ValueError(f"invalid job: {exc}") from exc

    if task_id <= 0:
        raise ValueError("task_id must be positive")
    if attempt <= 0:
        raise ValueError("attempt must be positive")
    if not query:
        raise ValueError("query is required")
    if len(query) > 8000:
        raise ValueError("query is too long (max 8000 characters)")
    if report_type not in ALLOWED_REPORT_TYPES:
        raise ValueError(f"unsupported report_type: {report_type}")
    if not report_path.is_absolute():
        raise ValueError("report_path must be absolute")

    return task_id, attempt, query, report_type, report_path


async def research(
    task_id: int,
    attempt: int,
    query: str,
    report_type: str,
    report_path: Path,
) -> None:
    repo = os.environ.get("GPT_RESEARCHER_PATH", "").strip()
    if repo:
        sys.path.insert(0, repo)

    from dotenv import load_dotenv

    if repo:
        load_dotenv(Path(repo) / ".env", override=False)
    else:
        load_dotenv(override=False)

    # The verified local configuration: DeepSeek + PubMed Central, max 2
    # results per query. TaskFlow-specific variables may override, but the
    # defaults are the configuration that was validated before this task.
    os.environ["RETRIEVER"] = os.environ.get(
        "TASKFLOW_RESEARCH_RETRIEVER", "pubmed_central"
    )
    os.environ["MAX_SEARCH_RESULTS_PER_QUERY"] = os.environ.get(
        "TASKFLOW_RESEARCH_MAX_RESULTS", "2"
    )
    # Do not enable GPT Researcher's private-URL override. TaskFlow's URL
    # safety checks stay in place; PubMed Central uses public endpoints.
    os.environ["ALLOW_PRIVATE_URLS"] = "false"

    if not os.getenv("OPENAI_API_KEY"):
        raise RuntimeError("OPENAI_API_KEY is not configured")

    from gpt_researcher import GPTResearcher

    emit(
        "stage",
        task_id=task_id,
        attempt=attempt,
        status="running",
        stage="preflight",
        retriever=os.environ.get("RETRIEVER"),
        report_type=report_type,
        python=sys.version.split()[0],
    )

    event_count: dict[str, int] = {}

    def observe(event: str, **fields) -> None:
        event_count[event] = event_count.get(event, 0) + 1
        safe_fields = {}
        for key, value in fields.items():
            if isinstance(value, (str, int, float, bool)) or value is None:
                if isinstance(value, str) and len(value) > 300:
                    value = value[:300] + "..."
                safe_fields[key] = value
        emit(
            "research_event",
            task_id=task_id,
            attempt=attempt,
            status="running",
            name=event,
            fields=safe_fields,
        )

    researcher = GPTResearcher(
        query=query,
        report_type=report_type,
        report_source="web",
        research_observer=observe,
    )

    emit(
        "stage",
        task_id=task_id,
        attempt=attempt,
        status="running",
        stage="conduct_research",
    )
    started = time.monotonic()
    context = await researcher.conduct_research()
    research_seconds = time.monotonic() - started

    sources = researcher.get_research_sources()
    if not event_count.get("candidate_discovered") or not sources:
        raise RuntimeError(
            "research produced no observed candidates or sources"
        )

    emit(
        "stage",
        task_id=task_id,
        attempt=attempt,
        status="running",
        stage="conduct_research",
        phase_status="completed",
        research_seconds=round(research_seconds, 3),
        context_characters=len(str(context)),
        source_count=len(sources),
    )

    emit(
        "stage",
        task_id=task_id,
        attempt=attempt,
        status="running",
        stage="write_report",
    )
    started = time.monotonic()
    report = await researcher.write_report()
    report_seconds = time.monotonic() - started

    if not isinstance(report, str) or not report.strip():
        raise RuntimeError("SDK returned an empty report")

    size, digest = atomic_write_report(report_path, report)

    emit(
        "completed",
        task_id=task_id,
        attempt=attempt,
        status="completed",
        stage="completed",
        report_path=str(report_path.expanduser().resolve()),
        report_type=report_type,
        bytes=size,
        sha256=digest,
        research_seconds=round(research_seconds, 3),
        report_seconds=round(report_seconds, 3),
        source_count=len(sources),
    )


def main() -> int:
    setup_event_stream()
    started = time.monotonic()

    try:
        job = load_job()
        task_id, attempt, query, report_type, report_path = validate_job(job)
    except Exception as exc:
        emit(
            "error",
            status="failed",
            stage="validate",
            error_type=type(exc).__name__,
            message=str(exc)[:1000],
        )
        traceback.print_exc(file=sys.stderr)
        return 2

    emit(
        "started",
        task_id=task_id,
        attempt=attempt,
        status="running",
        stage="started",
        query=query,
        report_type=report_type,
        report_path=str(report_path),
    )

    try:
        asyncio.run(
            research(
                task_id,
                attempt,
                query,
                report_type,
                report_path,
            )
        )
        return 0
    except Exception as exc:
        emit(
            "error",
            task_id=task_id,
            attempt=attempt,
            status="failed",
            stage="research",
            error_type=type(exc).__name__,
            message=str(exc)[:1000],
            elapsed_ms=round((time.monotonic() - started) * 1000, 1),
        )
        traceback.print_exc(file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
