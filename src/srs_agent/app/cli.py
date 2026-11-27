"""Developer CLI for source inspection and explicit model connectivity checks."""

import asyncio
import json
from pathlib import Path
from typing import Annotated

import typer

from srs_agent import __version__
from srs_agent.config import Settings
from srs_agent.data.inspect_csv import inspect_csv
from srs_agent.llm.client import ModelClient, ModelError

app = typer.Typer(no_args_is_help=True, pretty_exceptions_enable=False)


def _version(value: bool):
    if value:
        typer.echo(f"srs-agent {__version__}")
        raise typer.Exit()


@app.callback()
def cli(
    version: Annotated[bool, typer.Option("--version", callback=_version, is_eager=True)] = False,
):
    """Inspect SRS inputs. ETL and Agent diagnosis are not implemented yet."""


@app.command("inspect")
def inspect_command(
    path: Annotated[Path, typer.Argument(exists=True, file_okay=True, dir_okay=False)],
    encoding: str = "auto",
    scs_khz: int | None = None,
    json_output: Annotated[bool, typer.Option("--json")] = False,
    output: Annotated[Path | None, typer.Option(help="Save a full JSON column profile")] = None,
):
    """Stream a CSV and report column selection, empty values and local time quality."""
    try:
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
    except (ValueError, OSError) as exc:
        typer.echo(f"Inspection failed: {exc}", err=True)
        raise typer.Exit(1) from None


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
