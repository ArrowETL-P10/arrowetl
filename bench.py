# /// script
# requires-python = ">=3.11"
# dependencies = ["psutil"]
# ///

"""Benchmark the ArrowETL binary across sink implementations."""

import argparse
import os
import resource
import shutil
import statistics
import subprocess
import tempfile
import time
from pathlib import Path

import psutil


POLL_INTERVAL = 0.02


def load_env_file(path: Path) -> dict[str, str]:
    values: dict[str, str] = {}
    if not path.is_file():
        return values
    for raw_line in path.read_text().splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        values[key.strip()] = value.strip().strip('"').strip("'")
    return values


def reset_warehouse(env: dict[str, str], starschema: Path) -> None:
    command = [
        "psql",
        "-X",
        "-q",
        "-v",
        "ON_ERROR_STOP=1",
        "-h",
        env.get("DW_HOST", "127.0.0.1"),
        "-p",
        env.get("DW_PORT", "55433"),
        "-U",
        env.get("USERNAME", env.get("USER", "postgres")),
        "-d",
        env.get("DW_DATABASE", "pygrametl_dw"),
        "-f",
        str(starschema),
    ]
    subprocess.run(
        command,
        env={**env, "PGOPTIONS": "-c client_min_messages=warning"},
        check=True,
    )


def run_once(
    binary: Path,
    repo_root: Path,
    base_env: dict[str, str],
    sink: str,
    starschema: Path,
) -> dict[str, float]:
    env = dict(base_env)
    env["ETL_SINK"] = sink

    csv_dir: str | None = None
    if sink == "csv":
        csv_dir = tempfile.mkdtemp(prefix="arrowetl-csv-")
        env["ETL_OUTPUT_DIR"] = csv_dir
    elif sink == "postgres":
        reset_warehouse(env, starschema)

    cpu_before = resource.getrusage(resource.RUSAGE_CHILDREN)
    started = time.perf_counter()
    process = subprocess.Popen([str(binary)], cwd=repo_root, env=env)
    ps_process = psutil.Process(process.pid)
    peak_pss = 0

    try:
        while process.poll() is None:
            try:
                tree = [ps_process, *ps_process.children(recursive=True)]
                pss = 0
                for item in tree:
                    try:
                        pss += item.memory_full_info().pss
                    except (psutil.NoSuchProcess, psutil.AccessDenied):
                        pass
                peak_pss = max(peak_pss, pss)
            except psutil.NoSuchProcess:
                pass
            time.sleep(POLL_INTERVAL)
        returncode = process.wait()
    finally:
        if csv_dir is not None:
            shutil.rmtree(csv_dir, ignore_errors=True)

    wall = time.perf_counter() - started
    cpu_after = resource.getrusage(resource.RUSAGE_CHILDREN)
    cpu = (cpu_after.ru_utime - cpu_before.ru_utime) + (
        cpu_after.ru_stime - cpu_before.ru_stime
    )

    if returncode != 0:
        raise subprocess.CalledProcessError(returncode, [str(binary)])

    return {
        "wall": wall,
        "cpu": cpu,
        "cpu_percent": (cpu / wall * 100.0) if wall > 0 else 0.0,
        "pss_mb": peak_pss / (1024 * 1024),
    }


def run_sink(
    sink: str,
    runs: int,
    warmup: int,
    binary: Path,
    repo_root: Path,
    env: dict[str, str],
    starschema: Path,
) -> list[dict[str, float]]:
    for warmup_index in range(1, warmup + 1):
        metrics = run_once(binary, repo_root, env, sink, starschema)
        print(
            f"{sink} warmup {warmup_index}/{warmup}: "
            f"wall={metrics['wall']:.3f}s "
            f"cpu={metrics['cpu']:.3f}s ({metrics['cpu_percent']:.0f}%) "
            f"pss={metrics['pss_mb']:.1f}MiB"
        )

    results = []
    for run_index in range(1, runs + 1):
        metrics = run_once(binary, repo_root, env, sink, starschema)
        results.append(metrics)
        print(
            f"{sink} run {run_index}/{runs}: "
            f"wall={metrics['wall']:.3f}s "
            f"cpu={metrics['cpu']:.3f}s ({metrics['cpu_percent']:.0f}%) "
            f"pss={metrics['pss_mb']:.1f}MiB"
        )

    walls = [r["wall"] for r in results]
    cpus = [r["cpu"] for r in results]
    percentages = [r["cpu_percent"] for r in results]
    pss_values = [r["pss_mb"] for r in results]
    print(
        f"{sink} summary: "
        f"wall median={statistics.median(walls):.3f}s "
        f"min={min(walls):.3f}s max={max(walls):.3f}s | "
        f"cpu median={statistics.median(cpus):.3f}s "
        f"({statistics.median(percentages):.0f}%) | "
        f"pss peak={max(pss_values):.1f}MiB"
    )
    return results


def main() -> int:
    repo_root = Path(__file__).resolve().parent
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--runs", type=int, default=5)
    parser.add_argument("--warmup", type=int, default=1)
    parser.add_argument(
        "--sinks",
        nargs="+",
        choices=["memory", "csv", "postgres"],
        default=["memory", "csv", "postgres"],
    )
    parser.add_argument(
        "--binary",
        type=Path,
        default=repo_root / "target" / "release" / "arrowetl",
    )
    parser.add_argument(
        "--env-file",
        type=Path,
        default=repo_root.parent / "Workflow" / ".env",
    )
    parser.add_argument(
        "--starschema",
        type=Path,
        default=repo_root.parent / "Workflow" / "starschema.sql",
    )
    args = parser.parse_args()

    if args.runs < 1:
        parser.error("--runs must be at least 1")
    if args.warmup < 0:
        parser.error("--warmup must be non-negative")
    binary = args.binary.resolve()
    if not binary.is_file():
        parser.error(f"binary not found: {binary} (run `cargo build --release`)")

    env = dict(os.environ)
    for key, value in load_env_file(args.env_file).items():
        env.setdefault(key, value)

    for sink in args.sinks:
        if sink == "postgres" and not args.starschema.is_file():
            parser.error(f"starschema not found: {args.starschema}")
        run_sink(
            sink,
            args.runs,
            args.warmup,
            binary,
            repo_root,
            env,
            args.starschema.resolve(),
        )

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
