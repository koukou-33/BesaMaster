"""Developer CLI for source inspection and explicit model connectivity checks."""

import asyncio
import json
import sqlite3
from contextlib import contextmanager
from pathlib import Path
from typing import Annotated

import duckdb
import pyarrow as pa
import typer

from srs_agent import __version__
from srs_agent.config import Settings, WorkspaceSettings
from srs_agent.data.inspect_csv import inspect_csv
from srs_agent.data.query import explain_record, query_metric
from srs_agent.data.workspace import Workspace
from srs_agent.llm.client import ModelClient, ModelError
from srs_agent.schemas import QueryScope, Run

app = typer.Typer(no_args_is_help=True, pretty_exceptions_enable=False)


def _version(value: bool):
    if value:
        typer.echo(f"srs-agent {__version__}")
        raise typer.Exit()


@app.callback()
def cli(
    version: Annotated[bool, typer.Option("--version", callback=_version, is_eager=True)] = False,
):
    """Inspect, ingest, query and trace SRS data. Agent diagnosis is not implemented yet."""


@app.command("inspect")
def inspect_command(
    path: Annotated[
        Path | None, typer.Argument(exists=True, file_okay=True, dir_okay=False)
    ] = None,
    encoding: str = "auto",
    scs_khz: int | None = None,
    json_output: Annotated[bool, typer.Option("--json")] = False,
    output: Annotated[Path | None, typer.Option(help="Save a full JSON column profile")] = None,
    run: str | None = None,
    workspace: Path | None = None,
):
    """Stream a CSV and report column selection, empty values and local time quality."""
    with data_errors():
        if (path is None) == (run is None):
            raise ValueError("Specify exactly one CSV path or --run")
        if run is not None:
            if output or json_output or encoding != "auto" or scs_khz is not None:
                raise ValueError("CSV profile options cannot be used with --run")
            emit(open_workspace(workspace).describe(run))
            return
        if output and output.resolve() == path.resolve():
            raise ValueError("Output must not overwrite the source CSV")
        profile = inspect_csv(path, encoding, scs_khz)
        if output:
            output.parent.mkdir(parents=True, exist_ok=True)
            with output.open("x", encoding="utf-8") as stream:
                stream.write(profile.model_dump_json(indent=2) + "\n")
        if json_output:
            typer.echo(profile.model_dump_json(indent=2))
        else:
            typer.echo(
                json.dumps(profile.model_dump(exclude={"columns"}), ensure_ascii=False, indent=2)
            )


@contextmanager
def data_errors():
    try:
        yield
    except (ValueError, OSError, sqlite3.Error, duckdb.Error, pa.ArrowException) as exc:
        typer.echo(f"Data operation failed: {exc}", err=True)
        raise typer.Exit(1) from None


def open_workspace(path: Path | None) -> Workspace:
    return Workspace(path if path is not None else WorkspaceSettings().srs_workspace_dir)


def emit(result: dict):
    typer.echo(json.dumps(result, ensure_ascii=False, indent=2, allow_nan=False))


def configured_model():
    try:
        settings = Settings()
        settings.require_model()
    except ValueError:
        raise ValueError("Model configuration invalid or incomplete; check local .env") from None
    return ModelClient(settings)


@app.command("ingest")
def ingest_command(
    path: Annotated[Path, typer.Argument(exists=True, file_okay=True, dir_okay=False)],
    run: Annotated[str, typer.Option()],
    experiment: Annotated[str, typer.Option()],
    arm: str = "SINGLE",
    repetition: int = 1,
    encoding: str = "auto",
    scs_khz: int | None = None,
    workspace: Path | None = None,
):
    """Archive a CSV and publish its Parquet data to a run atomically."""
    with data_errors():
        result = open_workspace(workspace).ingest(
            path,
            Run(run_id=run, experiment_id=experiment, arm=arm, repetition=repetition),
            encoding,
            scs_khz,
        )
        emit(result.model_dump())


@app.command("query")
def query_command(
    run: Annotated[str, typer.Option()],
    metric: Annotated[str, typer.Option()],
    cell: str | None = None,
    crnti: str | None = None,
    file_id: str | None = None,
    domain_id: str | None = None,
    start_slot: int | None = None,
    end_slot: int | None = None,
    limit: int = 6,
    workspace: Path | None = None,
):
    """Summarize finite raw numeric values and save an immutable evidence artifact."""
    with data_errors():
        emit(
            query_metric(
                open_workspace(workspace),
                QueryScope(
                    run_id=run,
                    metric=metric,
                    cell=cell,
                    crnti=crnti,
                    file_id=file_id,
                    domain_id=domain_id,
                    start_slot=start_slot,
                    end_slot=end_slot,
                ),
                limit,
            )
        )


@app.command("explain")
def explain_command(
    run: Annotated[str, typer.Option()],
    record_id: Annotated[str, typer.Option()],
    include_empty: bool = False,
    workspace: Path | None = None,
):
    """Return archived original cell values, coordinates and block audit for one record."""
    with data_errors():
        emit(explain_record(open_workspace(workspace), run, record_id, include_empty))


@app.command("chart")
def chart_command(
    run: Annotated[str, typer.Option()],
    metric: Annotated[str, typer.Option()],
    cell: str | None = None,
    crnti: str | None = None,
    file_id: str | None = None,
    domain_id: str | None = None,
    start_slot: int | None = None,
    end_slot: int | None = None,
    max_gap_slots: int = 1,
    max_points: int = 500000,
    workspace: Path | None = None,
):
    """Export an offline WebGL chart, full plotted series and provenance manifest."""
    from srs_agent.reporting.chart_html import build_chart

    with data_errors():
        emit(
            build_chart(
                open_workspace(workspace),
                QueryScope(
                    run_id=run,
                    metric=metric,
                    cell=cell,
                    crnti=crnti,
                    file_id=file_id,
                    domain_id=domain_id,
                    start_slot=start_slot,
                    end_slot=end_slot,
                ),
                max_gap_slots,
                max_points,
            )
        )


@app.command("nonzero")
def nonzero_command(
    run: Annotated[str, typer.Option()],
    metric: Annotated[str, typer.Option()],
    cell: str | None = None,
    crnti: str | None = None,
    file_id: str | None = None,
    domain_id: str | None = None,
    start_slot: int | None = None,
    end_slot: int | None = None,
    workspace: Path | None = None,
):
    """Count TRUE/FALSE/UNKNOWN raw nonzero records and preserve denominators."""
    from srs_agent.analysis.activation import analyze_nonzero

    with data_errors():
        emit(
            analyze_nonzero(
                open_workspace(workspace),
                QueryScope(
                    run_id=run,
                    metric=metric,
                    cell=cell,
                    crnti=crnti,
                    file_id=file_id,
                    domain_id=domain_id,
                    start_slot=start_slot,
                    end_slot=end_slot,
                ),
            )
        )


@app.command("compare")
def compare_command(
    run_a: Annotated[list[str], typer.Option()],
    run_b: Annotated[list[str], typer.Option()],
    metric: Annotated[str, typer.Option()],
    cell: str | None = None,
    crnti: str | None = None,
    stratify_metric: str | None = None,
    bin_width: float = 5.0,
    min_samples: int = 5,
    workspace: Path | None = None,
):
    """Describe A/B differences, repetitions, composition and common-support strata."""
    from srs_agent.analysis.comparison import compare_runs

    with data_errors():
        emit(
            compare_runs(
                open_workspace(workspace),
                run_a,
                run_b,
                metric,
                cell=cell,
                crnti=crnti,
                stratify_metric=stratify_metric,
                bin_width=bin_width,
                min_samples=min_samples,
            )
        )


@app.command("changes")
def changes_command(
    run: Annotated[str, typer.Option()],
    metric: Annotated[str, typer.Option()],
    cell: str | None = None,
    crnti: str | None = None,
    file_id: str | None = None,
    domain_id: str | None = None,
    start_slot: int | None = None,
    end_slot: int | None = None,
    window: int = 5,
    min_delta: float = 1.0,
    max_gap_slots: int = 1,
    max_events: int = 100,
    workspace: Path | None = None,
):
    """Find raw-value mean-shift/spike candidates within contiguous entity segments."""
    from srs_agent.analysis.changes import detect_changes

    with data_errors():
        emit(
            detect_changes(
                open_workspace(workspace),
                QueryScope(
                    run_id=run,
                    metric=metric,
                    cell=cell,
                    crnti=crnti,
                    file_id=file_id,
                    domain_id=domain_id,
                    start_slot=start_slot,
                    end_slot=end_slot,
                ),
                window=window,
                min_delta=min_delta,
                max_gap_slots=max_gap_slots,
                max_events=max_events,
            )
        )


@app.command("coupling")
def coupling_command(
    run: Annotated[str, typer.Option()],
    metric: Annotated[str, typer.Option()],
    metric_y: Annotated[str, typer.Option()],
    third_metric: str | None = None,
    cell: str | None = None,
    crnti: str | None = None,
    file_id: str | None = None,
    domain_id: str | None = None,
    start_slot: int | None = None,
    end_slot: int | None = None,
    max_lag_slots: int = 4,
    min_pairs: int = 5,
    max_gap_slots: int = 1,
    workspace: Path | None = None,
):
    """Scan exact-slot Spearman lags within entities; no physical or causal claims."""
    from srs_agent.analysis.coupling import analyze_coupling

    with data_errors():
        emit(
            analyze_coupling(
                open_workspace(workspace),
                QueryScope(
                    run_id=run,
                    metric=metric,
                    cell=cell,
                    crnti=crnti,
                    file_id=file_id,
                    domain_id=domain_id,
                    start_slot=start_slot,
                    end_slot=end_slot,
                ),
                metric_y,
                third_metric=third_metric,
                max_lag_slots=max_lag_slots,
                min_pairs=min_pairs,
                max_gap_slots=max_gap_slots,
            )
        )


@app.command("serve")
def serve_command(workspace: Path | None = None, port: int = 8765):
    """Start the loopback-only workbench for CSV import, analysis, reports and selections."""
    from srs_agent.app.workbench import serve

    with data_errors():
        serve(open_workspace(workspace), port)


@app.command("ask")
def ask_command(
    question: Annotated[str, typer.Argument()],
    run: str | None = None,
    run_a: Annotated[list[str] | None, typer.Option()] = None,
    run_b: Annotated[list[str] | None, typer.Option()] = None,
    cell: str | None = None,
    crnti: str | None = None,
    file_id: str | None = None,
    domain_id: str | None = None,
    start_slot: int | None = None,
    end_slot: int | None = None,
    budget_seconds: float = 180,
    workspace: Path | None = None,
):
    """Plan via the configured model; execute bounded local tools and render factual HTML."""
    from srs_agent.agent.contracts import AskRequest
    from srs_agent.agent.engine import start_job

    with data_errors():
        request = AskRequest(
            question=question,
            run_id=run,
            runs_a=run_a or [],
            runs_b=run_b or [],
            cell=cell,
            crnti=crnti,
            file_id=file_id,
            domain_id=domain_id,
            start_slot=start_slot,
            end_slot=end_slot,
            budget_seconds=budget_seconds,
        )
        emit(asyncio.run(start_job(open_workspace(workspace), request, configured_model())))


@app.command("resume")
def resume_command(job_id: str, workspace: Path | None = None):
    """Resume a job using its remaining original budget and verified completed evidence."""
    from srs_agent.agent.engine import job_folder, resume_job

    with data_errors():
        ws = open_workspace(workspace)
        state = json.loads((job_folder(ws, job_id) / "state.json").read_text(encoding="utf-8"))
        planner = None
        if state["plan"] is None:
            planner = configured_model()
        emit(asyncio.run(resume_job(ws, job_id, planner)))


@app.command("cancel")
def cancel_command(job_id: str, workspace: Path | None = None):
    """Request cancellation of a running analysis without deleting its evidence."""
    from srs_agent.agent.engine import cancel_job

    with data_errors():
        emit(cancel_job(open_workspace(workspace), job_id))


@app.command("case-draft")
def case_draft_command(
    job_id: Annotated[str, typer.Option()],
    title: Annotated[str, typer.Option()],
    conclusion: Annotated[str, typer.Option()],
    workspace: Path | None = None,
):
    """Create an evidence-bound case draft; not retrievable until explicitly reviewed."""
    from srs_agent.knowledge.store import CaseStore

    with data_errors():
        emit(CaseStore(open_workspace(workspace)).draft(job_id, title, conclusion))


@app.command("case-review")
def case_review_command(
    case_id: str,
    revision: Annotated[int, typer.Option()],
    decision: Annotated[str, typer.Option()],
    reviewer: Annotated[str, typer.Option()],
    note: str = "",
    workspace: Path | None = None,
):
    """Explicitly approve/reject a draft or revoke an approved case; retain revision history."""
    from srs_agent.knowledge.store import CaseStore

    with data_errors():
        emit(
            CaseStore(open_workspace(workspace)).review(case_id, revision, decision, reviewer, note)
        )


@app.command("case-history")
def case_history_command(case_id: str, workspace: Path | None = None):
    from srs_agent.knowledge.store import CaseStore

    with data_errors():
        emit({"revisions": CaseStore(open_workspace(workspace)).history(case_id)})


@app.command("knowledge")
def knowledge_command(
    query: str,
    source_type: str = "L1_SRS",
    source_version: str = "srs-csv.v1",
    workspace: Path | None = None,
):
    """Search only reviewed, evidence-valid cases with strict source/version isolation."""
    from srs_agent.knowledge.store import CaseStore

    with data_errors():
        emit(
            {
                "cases": CaseStore(open_workspace(workspace)).search(
                    query, source_type=source_type, source_version=source_version
                )
            }
        )


@app.command("handoff")
def handoff_command(
    job_id: Annotated[str, typer.Option()], note: str = "", workspace: Path | None = None
):
    """Package verified facts for later code investigation; does not inspect or infer source code."""
    from srs_agent.reporting.handoff import build_handoff

    with data_errors():
        emit(build_handoff(open_workspace(workspace), job_id, note))


@app.command("model-check")
def model_check():
    """Send one synthetic JSON probe to the configured model; no CSV data is sent."""
    try:
        settings = Settings()
        settings.require_model()
    except ValueError:
        typer.echo("Model configuration invalid or incomplete; check local .env", err=True)
        raise typer.Exit(1) from None
    try:
        result = asyncio.run(
            ModelClient(settings).chat_json(
                [{"role": "user", "content": 'Return only a JSON object: {"ok":true}'}]
            )
        )
        if result.get("ok") is not True:
            raise ModelError("Model probe returned an unexpected result")
        typer.echo("Model connection OK (JSON response verified)")
    except ModelError as exc:
        typer.echo(str(exc), err=True)
        raise typer.Exit(1) from None


def main() -> None:
    app()
