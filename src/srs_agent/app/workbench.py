"""Loopback-only workbench with bounded requests and explicit local job actions."""

import asyncio
import hmac
import json
import re
import secrets
import threading
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from importlib.resources import files
from pathlib import Path
from urllib.parse import parse_qs, urlsplit
from uuid import uuid4

from srs_agent.agent.contracts import AskRequest, Plan
from srs_agent.agent.engine import cancel_job, create_job, inputs, job_folder, resume_job
from srs_agent.agent.gate import load_evidence, verify_evidence
from srs_agent.analysis.selection import Selection, summarize_selection
from srs_agent.config import Settings
from srs_agent.data.etl_srs import sha256
from srs_agent.data.workspace import Workspace, WorkspaceError
from srs_agent.knowledge.store import CaseStore
from srs_agent.llm.client import ModelClient
from srs_agent.reporting.handoff import build_handoff
from srs_agent.schemas import Run


def catalog(workspace):
    if not workspace.database.exists():
        return []
    with closing(workspace._connect()) as connection:
        return [dict(row) for row in connection.execute("SELECT * FROM runs ORDER BY run_id")]


class Workbench(ThreadingHTTPServer):
    daemon_threads = True

    def __init__(self, workspace, port=8765):
        super().__init__(("127.0.0.1", port), Handler)
        self.workspace = workspace
        self.token = secrets.token_urlsafe(32)
        self.origin = f"http://127.0.0.1:{self.server_port}"
        self.executor = ThreadPoolExecutor(max_workers=2)
        self.capacity = threading.BoundedSemaphore(2)
        self.active = set()
        self.active_lock = threading.Lock()

    def submit(self, request=None, plan=None, resume_id=None):
        if not self.capacity.acquire(blocking=False):
            raise WorkspaceError("Two analyses are running; wait or cancel one")
        try:
            planner = None
            if plan is None and resume_id is None:
                try:
                    settings = Settings()
                    settings.require_model()
                except ValueError:
                    raise WorkspaceError(
                        "Model configuration invalid; manual analysis is available"
                    ) from None
                planner = ModelClient(settings)
            if resume_id:
                state = json.loads(
                    (job_folder(self.workspace, resume_id) / "state.json").read_text(
                        encoding="utf-8"
                    )
                )
                if state["plan"] is None:
                    try:
                        settings = Settings()
                        settings.require_model()
                    except ValueError:
                        raise WorkspaceError("Model configuration invalid") from None
                    planner = ModelClient(settings)
            job_id = resume_id or create_job(self.workspace, request, plan)
            with self.active_lock:
                if job_id in self.active:
                    raise WorkspaceError("Job is already running")
                self.active.add(job_id)

            def work():
                try:
                    asyncio.run(resume_job(self.workspace, job_id, planner))
                finally:
                    with self.active_lock:
                        self.active.discard(job_id)
                    self.capacity.release()

            self.executor.submit(work)
            return job_id
        except (ValueError, OSError, RuntimeError, KeyError):
            self.capacity.release()
            raise

    def server_close(self):
        with self.active_lock:
            active = list(self.active)
        for job_id in active:
            cancel_job(self.workspace, job_id)
        self.executor.shutdown(wait=True, cancel_futures=True)
        super().server_close()


class Handler(BaseHTTPRequestHandler):
    server: Workbench

    def setup(self):
        super().setup()
        self.connection.settimeout(30)

    def log_message(self, *_args):
        pass

    def respond(self, value, status=200, content_type="application/json; charset=utf-8"):
        body = (
            value
            if isinstance(value, bytes)
            else json.dumps(value, ensure_ascii=False, allow_nan=False).encode()
        )
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.send_header("X-Content-Type-Options", "nosniff")
        self.send_header("Referrer-Policy", "no-referrer")
        self.send_header("X-Frame-Options", "SAMEORIGIN")
        self.end_headers()
        self.wfile.write(body)

    def authorized(self, write=False):
        if self.headers.get("Host") != urlsplit(self.server.origin).netloc:
            raise WorkspaceError("Unexpected Host")
        origin = self.headers.get("Origin")
        if origin is not None and origin != self.server.origin:
            raise WorkspaceError("Cross-origin request rejected")
        if write and not hmac.compare_digest(
            self.headers.get("X-Besa-Token", ""), self.server.token
        ):
            raise WorkspaceError("Missing request token")

    def do_GET(self):
        try:
            self.authorized()
            url = urlsplit(self.path)
            if url.path == "/":
                document = (
                    files("srs_agent.app")
                    .joinpath("templates/workbench.html")
                    .read_text(encoding="utf-8")
                    .replace("@@TOKEN@@", self.server.token)
                )
                return self.respond(document.encode(), content_type="text/html; charset=utf-8")
            if url.path == "/api/runs":
                return self.respond(catalog(self.server.workspace))
            if url.path == "/api/knowledge":
                return self.respond(
                    CaseStore(self.server.workspace).search(parse_qs(url.query)["query"][0])
                )
            if url.path == "/api/case-history":
                return self.respond(
                    CaseStore(self.server.workspace).history(parse_qs(url.query)["case_id"][0])
                )
            if url.path == "/api/fields":
                run = parse_qs(url.query)["run"][0]
                _, data = inputs(self.server.workspace, AskRequest(question="字段目录", run_id=run))
                return self.respond(data)
            if url.path == "/api/jobs":
                paths = sorted(
                    (self.server.workspace.root / "jobs").glob("*/state.json"),
                    key=lambda p: p.stat().st_mtime,
                    reverse=True,
                )[:50]
                jobs = []
                for path in paths:
                    state = json.loads(path.read_text(encoding="utf-8"))
                    jobs.append(
                        {
                            k: state[k]
                            for k in ("job_id", "status", "request", "goals", "spent_seconds")
                        }
                    )
                return self.respond(jobs)
            if url.path.startswith("/content/job/"):
                job_id = url.path.removeprefix("/content/job/")
                folder = job_folder(self.server.workspace, job_id)
                state = json.loads((folder / "state.json").read_text(encoding="utf-8"))
                request = AskRequest.model_validate(state["request"])
                current, _ = inputs(self.server.workspace, request)
                if current != state["input_snapshot"]:
                    raise WorkspaceError("Report inputs changed; create a new analysis")
                plan = Plan.model_validate(state["plan"]) if state["plan"] else None
                for goal in state["goals"]:
                    if "artifact_id" in goal:
                        verify_evidence(
                            self.server.workspace,
                            request,
                            plan.actions[goal["index"]],
                            goal["artifact_id"],
                            current,
                            goal["artifact_sha256"],
                        )
                report = folder / "report.html"
                if sha256(report) != state.get("report_sha256"):
                    raise WorkspaceError("Report integrity failed; resume to regenerate")
                document = report.read_text(encoding="utf-8").replace(
                    self.server.workspace.root.as_uri() + "/artifacts/", "/content/artifact/"
                )
                return self.respond(document.encode(), content_type="text/html; charset=utf-8")
            if url.path.startswith("/content/handoff/"):
                handoff_id = url.path.removeprefix("/content/handoff/")
                if not re.fullmatch(r"handoff_[0-9a-f]{32}", handoff_id):
                    raise WorkspaceError("Invalid handoff ID")
                folder = self.server.workspace._inside("handoffs/" + handoff_id)
                info = json.loads((folder / "package.json").read_text(encoding="utf-8"))
                archive = folder / "handoff.zip"
                if sha256(archive) != info["archive_sha256"]:
                    raise WorkspaceError("Handoff package changed")
                return self.respond(archive.read_bytes(), content_type="application/zip")
            if url.path.startswith("/content/artifact/"):
                name = url.path.removeprefix("/content/artifact/")
                match = re.fullmatch(
                    r"(art_[0-9a-f]{32})(\.json|/(chart\.html|series\.parquet|manifest\.json))",
                    name,
                )
                if not match:
                    raise WorkspaceError("Invalid artifact path")
                _, _, _ = load_evidence(self.server.workspace, match[1])
                path = self.server.workspace._inside("artifacts/" + name)
                content_type = (
                    "text/html; charset=utf-8"
                    if path.suffix == ".html"
                    else "application/json; charset=utf-8"
                    if path.suffix == ".json"
                    else "application/octet-stream"
                )
                return self.respond(path.read_bytes(), content_type=content_type)
            return self.respond({"error": "Not found"}, 404)
        except (ValueError, OSError, KeyError, TypeError, IndexError):
            return self.respond({"error": "请求无效、资源不可用或完整性核验失败"}, 400)

    def body_json(self, maximum=65536):
        if self.headers.get("Content-Type", "").split(";")[0] != "application/json":
            raise WorkspaceError("JSON content type required")
        length = int(self.headers.get("Content-Length", "0"))
        if not 0 < length <= maximum:
            raise WorkspaceError("Invalid request size")
        return json.loads(self.rfile.read(length))

    def do_POST(self):
        try:
            self.authorized(write=True)
            url = urlsplit(self.path)
            ws = self.server.workspace
            if url.path == "/api/ingest":
                query = parse_qs(url.query)
                name = query["filename"][0]
                if (
                    Path(name).name != name
                    or Path(name).suffix.lower() != ".csv"
                    or len(name) > 200
                ):
                    raise WorkspaceError("Invalid CSV name")
                length = int(self.headers.get("Content-Length", "0"))
                if not 0 < length <= 200 * 1024 * 1024:
                    raise WorkspaceError("CSV must be within 200 MiB")
                run = Run(
                    run_id=query["run_id"][0],
                    experiment_id=query["experiment_id"][0],
                    arm=query.get("arm", ["SINGLE"])[0],
                    repetition=int(query.get("repetition", ["1"])[0]),
                )
                folder = ws._inside("uploads/" + uuid4().hex)
                folder.mkdir(parents=True)
                path = folder / name
                with path.open("xb") as stream:
                    remaining = length
                    while remaining:
                        chunk = self.rfile.read(min(remaining, 1024 * 1024))
                        if not chunk:
                            raise WorkspaceError("Incomplete upload")
                        stream.write(chunk)
                        remaining -= len(chunk)
                return self.respond(ws.ingest(path, run).model_dump())
            if url.path == "/api/jobs":
                payload = self.body_json()
                if set(payload) - {"request", "plan"}:
                    raise WorkspaceError("Unknown job fields")
                request = AskRequest.model_validate(payload["request"])
                plan = (
                    Plan.model_validate(payload["plan"])
                    if payload.get("plan") is not None
                    else None
                )
                job_id = self.server.submit(request, plan)
                return self.respond({"job_id": job_id}, 202)
            if url.path == "/api/case-draft":
                payload = self.body_json()
                if set(payload) != {"job_id", "title", "conclusion"}:
                    raise WorkspaceError("Invalid case draft fields")
                return self.respond(CaseStore(ws).draft(**payload))
            if url.path == "/api/case-review":
                payload = self.body_json()
                if set(payload) - {"case_id", "revision", "decision", "reviewer", "note"}:
                    raise WorkspaceError("Invalid case review fields")
                return self.respond(CaseStore(ws).review(**payload))
            if url.path in ("/api/cancel", "/api/resume"):
                job_id = self.body_json()["job_id"]
                result = (
                    cancel_job(ws, job_id)
                    if url.path.endswith("cancel")
                    else {"job_id": self.server.submit(resume_id=job_id)}
                )
                return self.respond(result)
            if url.path == "/api/selection":
                result = summarize_selection(
                    ws, Selection.model_validate(self.body_json(32 * 1024 * 1024))
                )
                return self.respond({k: v for k, v in result.items() if k != "record_ids"})
            if url.path == "/api/handoff":
                payload = self.body_json()
                if set(payload) - {"job_id", "note"}:
                    raise WorkspaceError("Invalid handoff request")
                return self.respond(build_handoff(ws, **payload))
            return self.respond({"error": "Not found"}, 404)
        except (ValueError, OSError, RuntimeError, KeyError, TypeError, IndexError):
            return self.respond(
                {"error": "操作未完成：请检查数据范围、参数、模型配置或并发任务数量"}, 400
            )


def serve(workspace: Workspace, port=8765):
    if not 1 <= port <= 65535:
        raise WorkspaceError("Port must be in 1..65535")
    with Workbench(workspace, port) as server:
        print(f"BesaMaster workbench: {server.origin}", flush=True)
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            pass
