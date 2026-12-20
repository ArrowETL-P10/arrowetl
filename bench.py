# /// script
# requires-python = ">=3.11"
# dependencies = ["psutil", "pandas", "python-dotenv", "psycopg[c]"]
# ///

"""Benchmark ArrowETL's Rust example or Python workflow across sinks."""

import argparse
import os
import resource
import shutil
import subprocess
import tempfile
import time
from pathlib import Path

import pandas as pd
import psutil
import psycopg
from dotenv import load_dotenv

REPO_ROOT = Path(__file__).resolve().parent
RUST_EXAMPLE = REPO_ROOT / "target" / "release" / "examples" / "rust_workflow"
PYTHON = REPO_ROOT / "python" / ".venv" / "bin" / "python"
PYTHON_EXAMPLE = REPO_ROOT / "python" / "examples" / "polars_workflow.py"
DATA_DIR = REPO_ROOT / "data"
SCHEMA_FILE = REPO_ROOT.parent / "Workflow" / "starschema.sql"
ENV_FILE = REPO_ROOT.parent / "Workflow" / ".env"

POLL_INTERVAL = 0.02
MIB = 1024.0 * 1024.0


def measure(command: list[str], cwd: Path, env: dict[str, str]) -> dict[str, float]:
    """Run one subprocess and sample its wall, CPU, and process-tree PSS."""
    cpu_before = resource.getrusage(resource.RUSAGE_CHILDREN)
    started = time.perf_counter()
    process = subprocess.Popen(command, cwd=cwd, env=env)
    ps_process = psutil.Process(process.pid)
    samples: list[int] = []

    while process.poll() is None:
        try:
            tree = [ps_process, *ps_process.children(recursive=True)]
            pss = 0
            for item in tree:
                try:
                    pss += item.memory_full_info().pss
                except (psutil.NoSuchProcess, psutil.AccessDenied):
                    pass
            samples.append(pss)
        except psutil.NoSuchProcess:
            pass
        time.sleep(POLL_INTERVAL)
    returncode = process.wait()

    wall = time.perf_counter() - started
    cpu_after = resource.getrusage(resource.RUSAGE_CHILDREN)
    cpu = (cpu_after.ru_utime - cpu_before.ru_utime) + (
        cpu_after.ru_stime - cpu_before.ru_stime
    )
    if returncode != 0:
        raise subprocess.CalledProcessError(returncode, command)

    pss = pd.Series(samples, dtype=float) / MIB
    return {
        "wall": wall,
        "cpu": cpu,
        "cpu_pct": (cpu / wall * 100.0) if wall > 0 else 0.0,
        "pss_peak": pss.max(),
        "pss_mean": pss.mean(),
        "pss_median": pss.median(),
        "pss_p95": pss.quantile(0.95),
    }


def reset_warehouse(env: dict[str, str]) -> None:
    with psycopg.connect(
        host=env.get("DW_HOST", "127.0.0.1"),
        port=int(env.get("DW_PORT", "55433")),
        dbname=env.get("DW_DATABASE", "pygrametl_dw"),
        user=env.get("USERNAME", env.get("USER", "postgres")),
    ) as connection:
        connection.execute(SCHEMA_FILE.read_text())


def run_once(
    impl: str, sink: str, env: dict[str, str], batch_size: int
) -> dict[str, float]:
    run_env = dict(env)
    csv_dir: str | None = None
    if sink == "csv":
        csv_dir = tempfile.mkdtemp(prefix="arrowetl-csv-")
    elif sink == "postgres":
        reset_warehouse(run_env)

    if impl == "rust":
        run_env["ETL_SINK"] = sink
        if csv_dir is not None:
            run_env["ETL_OUTPUT_DIR"] = csv_dir
        command = [str(RUST_EXAMPLE)]
    else:
        command = [
            str(PYTHON),
            str(PYTHON_EXAMPLE),
            "--sink",
            sink,
            "--data-dir",
            str(DATA_DIR),
            "--batch-size",
            str(batch_size),
        ]
        if csv_dir is not None:
            command.extend(["--output-dir", csv_dir])

    try:
        return measure(command, REPO_ROOT, run_env)
    finally:
        if csv_dir is not None:
            shutil.rmtree(csv_dir, ignore_errors=True)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--runs", type=int, default=5)
    parser.add_argument("--warmup", type=int, default=1)
    parser.add_argument("--batch-size", type=int, default=8192)
    args = parser.parse_args()

    if args.runs < 1:
        parser.error("--runs must be at least 1")
    if args.warmup < 0:
        parser.error("--warmup must be non-negative")
    if args.batch_size < 1:
        parser.error("--batch-size must be at least 1")

    if not RUST_EXAMPLE.is_file():
        parser.error(
            f"Rust example not found: {RUST_EXAMPLE} "
            "(run `cargo build --release --example rust_workflow`)"
        )
    if not PYTHON.is_file():
        parser.error(f"python executable not found: {PYTHON}")
    if not PYTHON_EXAMPLE.is_file():
        parser.error(f"python example not found: {PYTHON_EXAMPLE}")
    if not DATA_DIR.is_dir():
        parser.error(f"data directory not found: {DATA_DIR}")
    if not SCHEMA_FILE.is_file():
        parser.error(f"starschema not found: {SCHEMA_FILE}")

    load_dotenv(ENV_FILE)
    env = dict(os.environ)

    for sink in ["memory", "csv", "postgres"]:
        for impl in ["rust", "python"]:
            for _ in range(args.warmup):
                run_once(impl, sink, env, args.batch_size)
            df = pd.DataFrame(
                [run_once(impl, sink, env, args.batch_size) for _ in range(args.runs)]
            )
            print(f"\n{impl}/{sink}")
            print(df.describe().round(3).to_string())
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
