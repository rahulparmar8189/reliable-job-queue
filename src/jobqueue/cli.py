import json
import sys
from datetime import timedelta
from typing import Annotated, Literal
from uuid import UUID

import psycopg
import typer

from jobqueue import db
from jobqueue.queue import replay as replay_job

app = typer.Typer(
    no_args_is_help=True,
    add_completion=False,
    help="Inspect the job queue. Connects to $JOBQUEUE_DSN (default: dbname=jobqueue).",
)

Type = Annotated[str | None, typer.Option("--type", help="Only jobs of this type.")]
Limit = Annotated[int, typer.Option(min=1, help="Show at most this many.")]


def clean(value) -> str:
    """One printable line: job data is untrusted and may hold terminal escape codes."""
    text = "" if value is None else str(value)
    return " ".join("".join(c if c.isprintable() else " " for c in text).split())


def table(header: list[str], rows: list[tuple]) -> None:
    lines = [header, *[[clean(v) for v in row] for row in rows]]
    widths = [max(map(len, column)) for column in zip(*lines)]
    for line in lines:
        typer.echo("  ".join(v.ljust(w) for v, w in zip(line, widths)).rstrip())


def seconds(delta: timedelta | None) -> str:
    return str(timedelta(seconds=int(delta.total_seconds()))) if delta else "-"


@app.command()
def stats():
    """Job counts by type and state.

    A growing OLDEST WAIT means no worker is keeping up with, or handles, that type.
    STALLED jobs lost their worker and will be picked up by the next free one.
    """
    with db.connect() as conn:
        rows = conn.execute(
            """
            SELECT type,
                count(*) FILTER (WHERE status = 'queued' AND run_at <= now()),
                count(*) FILTER (WHERE status = 'queued' AND run_at > now()),
                count(*) FILTER (WHERE status = 'running' AND lease_expires_at > now()),
                count(*) FILTER (WHERE status = 'running' AND lease_expires_at <= now()),
                count(*) FILTER (WHERE status = 'succeeded'),
                count(*) FILTER (WHERE status = 'dead'),
                max(now() - run_at) FILTER (WHERE status = 'queued' AND run_at <= now())
            FROM jobs GROUP BY type ORDER BY type
            """
        ).fetchall()
    if not rows:
        typer.echo("No jobs.")
        return
    header = ["TYPE", "READY", "SCHEDULED", "RUNNING", "STALLED", "SUCCEEDED", "DEAD", "OLDEST WAIT"]
    table(header, [(*row[:-1], seconds(row[-1])) for row in rows])


@app.command()
def ls(
    status: Annotated[
        Literal["queued", "running", "succeeded", "dead"] | None, typer.Option(help="Only this status.")
    ] = None,
    type: Type = None,
    limit: Limit = 20,
):
    """List jobs, newest first."""
    with db.connect() as conn:
        rows = conn.execute(
            """
            SELECT id, type, status, priority, attempts || '/' || max_attempts,
                   date_trunc('second', run_at), locked_by
            FROM jobs
            WHERE (%(status)s::text IS NULL OR status = %(status)s)
              AND (%(type)s::text IS NULL OR type = %(type)s)
            ORDER BY created_at DESC LIMIT %(limit)s
            """,
            {"status": status, "type": type, "limit": limit},
        ).fetchall()
    if not rows:
        typer.echo("No matching jobs.")
        return
    table(["ID", "TYPE", "STATUS", "PRIORITY", "ATTEMPTS", "RUN AT", "WORKER"], rows)


@app.command()
def dlq(type: Type = None, limit: Limit = 20):
    """Show dead jobs with their error and payload, most recent first."""
    where = "FROM jobs WHERE status = 'dead' AND (%(type)s::text IS NULL OR type = %(type)s)"
    params = {"type": type, "limit": limit}
    with db.connect() as conn:
        total = conn.execute(f"SELECT count(*) {where}", params).fetchone()[0]
        rows = conn.execute(
            f"""
            SELECT id, type, attempts, date_trunc('second', finished_at), last_error, payload
            {where} ORDER BY finished_at DESC LIMIT %(limit)s
            """,
            params,
        ).fetchall()
    for id, job_type, attempts, died, error, payload in rows:
        typer.echo(f"{id}  {clean(job_type)}  died {died} after {attempts} attempts")
        typer.echo(f"  error:   {clean(error)}")
        typer.echo(f"  payload: {clean(json.dumps(payload))}")
    typer.echo(f"{total} dead" + (f", showing {len(rows)}" if len(rows) < total else ""))


@app.command()
def replay(
    ids: Annotated[list[UUID] | None, typer.Argument(help="Dead jobs to requeue.")] = None,
    all: Annotated[bool, typer.Option("--all", help="Requeue every dead job.")] = False,
    type: Type = None,
):
    """Requeue dead jobs with a fresh set of attempts: by ID, or --all [--type TYPE]."""
    if bool(ids) == all or (type and not all):
        raise typer.BadParameter("give job IDs, or --all (optionally with --type)")
    with db.connect() as conn:
        if all:
            ids = [
                row[0]
                for row in conn.execute(
                    "SELECT id FROM jobs WHERE status = 'dead' AND (%(type)s::text IS NULL OR type = %(type)s)",
                    {"type": type},
                )
            ]
        skipped = [id for id in ids if not replay_job(conn, id)]
    typer.echo(f"Requeued {len(ids) - len(skipped)}")
    for id in skipped:
        typer.echo(f"Not a dead job: {id}", err=True)
    if skipped:
        raise typer.Exit(1)


def main() -> None:
    try:
        app()
    except psycopg.errors.UndefinedTable:
        sys.exit("No jobs table in this database. Apply schema.sql, or check JOBQUEUE_DSN.")
    except psycopg.OperationalError as e:
        sys.exit(f"Can't reach the database (JOBQUEUE_DSN): {e}")
