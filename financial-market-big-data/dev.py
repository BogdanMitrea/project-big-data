#!/usr/bin/env python3
"""Cross-platform task runner (macOS, Linux, Windows). Standard library only.

Same targets as the Makefile; the Makefile just calls this file. Usage:
    python dev.py <target> [options]        (Windows: py -3.11 dev.py <target>)
    python dev.py help

Examples:
    python dev.py setup
    python dev.py up
    python dev.py replay --rate 2000        (or set RATE=2000)
"""
import argparse
import os
import secrets
import shutil
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent
VENV = ROOT / ".venv"
WINDOWS = os.name == "nt"
VENV_BIN = VENV / ("Scripts" if WINDOWS else "bin")
VENV_PY = VENV_BIN / ("python.exe" if WINDOWS else "python")
COMPOSE = ["docker", "compose"]
TOOLS = COMPOSE + ["--profile", "tools", "run", "--rm"]
ALL_PROFILES = ["--profile", "app", "--profile", "live", "--profile", "tools"]
# numpy 1.26.4 / pyarrow 17.0.0 (pinned) ship wheels for Python 3.10-3.12 on macOS, Linux and Windows.
SUPPORTED_PY = ((3, 10), (3, 12))

TARGETS = {}


def target(help_text):
    def deco(fn):
        TARGETS[fn.__name__.replace("_", "-")] = (fn, help_text)
        return fn
    return deco


def run(cmd, check=True, **kw):
    print("+", " ".join(str(c) for c in cmd), flush=True)
    rc = subprocess.run([str(c) for c in cmd], cwd=ROOT, **kw).returncode
    if check and rc != 0:
        sys.exit(rc)
    return rc


def venv_python():
    if not VENV_PY.exists():
        sys.exit("No virtual environment found: run `python dev.py setup` first.")
    return VENV_PY


def need_docker():
    if shutil.which("docker") is None:
        sys.exit("docker not found on PATH. Install Docker Desktop (Windows/macOS) or Colima (macOS); see docs/deployment.md.")


@target("create .venv, install deps, create .env with random MinIO credentials")
def setup(args):
    lo, hi = SUPPORTED_PY
    if not lo <= sys.version_info[:2] <= hi:
        sys.exit(f"Python {sys.version.split()[0]} is not supported; use 3.10-3.12 "
                 "(e.g. `python3.11 dev.py setup`, or on Windows `py -3.11 dev.py setup`).")
    if not VENV_PY.exists():
        run([sys.executable, "-m", "venv", VENV])
    run([VENV_PY, "-m", "pip", "install", "-q", "--upgrade", "pip"])
    run([VENV_PY, "-m", "pip", "install", "-q", "-e", ".[dev,dashboard]"])
    env(args)


@target("create .env from .env.example with random MinIO credentials (kept if it exists)")
def env(args):
    dst = ROOT / ".env"
    if dst.exists():
        print(".env exists - kept")
        return
    lines = []
    for line in (ROOT / ".env.example").read_text(encoding="utf-8").splitlines():
        if line.startswith("MINIO_ACCESS_KEY="):
            line = f"MINIO_ACCESS_KEY=minio-{secrets.token_hex(4)}"
        elif line.startswith("MINIO_SECRET_KEY="):
            line = f"MINIO_SECRET_KEY={secrets.token_hex(12)}"
        lines.append(line)
    # newline="\n": LF endings on every OS, so Docker Compose reads the same values everywhere.
    with open(dst, "w", encoding="utf-8", newline="\n") as f:
        f.write("\n".join(lines) + "\n")
    print("created .env")


@target("offline synthetic sample + (best effort) real downloads: yfinance prices and SEC EDGAR fundamentals")
def data(args):
    py = venv_python()
    run([py, "scripts/generate_test_data.py"])
    if run([py, "scripts/download_historical_data.py"], check=False) != 0:
        print("download failed - continuing offline (use: python dev.py replay-sample)")
    if run([py, "scripts/download_company_data.py"], check=False) != 0:
        print("SEC EDGAR download failed - company fundamentals are optional")


@target("load SEC EDGAR company fundamentals into MinIO (same as the dashboard button; needs `up`)")
def company(args):
    need_docker()
    run(COMPOSE + ["exec", "-T", "ops-worker", "python", "scripts/download_company_data.py", "--to-lake"])


@target("build the two project images (services share them; building per service races on the tag)")
def images(args):
    need_docker()
    run(["docker", "build", "-q", "-t", "market-app:1.0", "-f", "docker/app.Dockerfile", "."])
    run(["docker", "build", "-q", "-t", "market-spark:1.0", "-f", "docker/spark.Dockerfile", "."])


@target("start Kafka, MinIO, Redis, archiver, streaming job, dashboard")
def up(args):
    images(args)
    run(COMPOSE + ["--profile", "app", "up", "-d"])
    print("Dashboard: http://localhost:8501 (the pipeline loads and refreshes its data by itself)   MinIO console: http://localhost:9001")


@target("stop everything (data volumes are kept)")
def down(args):
    need_docker()
    run(COMPOSE + ALL_PROFILES + ["down"])


@target("DANGER: stop and delete ALL volumes (Kafka, MinIO, Redis, checkpoints)")
def reset(args):
    need_docker()
    run(COMPOSE + ALL_PROFILES + ["down", "-v"])


def _rate(args):
    return str(args.rate if args.rate is not None else os.environ.get("RATE", "200"))


@target("replay the saved historical dataset into Kafka (--rate N or RATE=N events/s, 0 = max)")
def replay(args):
    need_docker()
    run(TOOLS + ["replay", "python", "scripts/replay_market_data.py", "--rate", _rate(args)])


@target("replay the synthetic offline sample")
def replay_sample(args):
    need_docker()
    run(TOOLS + ["replay", "python", "scripts/replay_market_data.py", "--dataset", "sample", "--rate", _rate(args)])


@target("run the PySpark batch job over the raw archive")
def batch(args):
    need_docker()
    run(TOOLS + ["batch-job"])


@target("wipe the streaming checkpoint so the job reprocesses Kafka from the beginning")
def clean_streaming(args):
    need_docker()
    run(COMPOSE + ["--profile", "app", "stop", "streaming-job"])
    run(COMPOSE + ["--profile", "app", "run", "--rm", "--no-deps", "--entrypoint", "sh", "streaming-job",
                   "-c", "rm -rf /checkpoints/streaming"])
    run(COMPOSE + ["--profile", "app", "up", "-d", "streaming-job"])


@target("unit tests on the host; integration tests skip if services are down")
def test(args):
    run([venv_python(), "-m", "pytest", "tests", "-q", "-m", "not acceptance"])


@target("Spark-based unit + integration tests inside the Spark image (needs `up` infra)")
def test_spark(args):
    images(args)
    run(TOOLS + ["spark-tests", "python3", "-m", "pytest", "tests", "-q", "-p", "no:cacheprovider", "-m", "not acceptance"])


@target("throughput/latency, partitioning, batch-scaling experiments (stops the app services while running)")
def experiments(args):
    images(args)
    run(COMPOSE + ["--profile", "app", "stop", "streaming-job", "dashboard", "ops-worker", "batch-worker"])
    run(COMPOSE + ["up", "-d", "kafka", "redis", "minio"])
    run(TOOLS + ["experiments", "python3", "scripts/run_experiments.py", "all", "--repeats", "3"])
    run(COMPOSE + ["--profile", "app", "up", "-d"])


@target("kill -9 the streaming job mid-stream in an isolated stack (stop the main stack first: down)")
def recovery(args):
    need_docker()
    run([venv_python(), "scripts/run_recovery_experiment.py", "--repeats", "3"])


@target("regenerate docs/experiments.md + charts from measured results")
def report(args):
    run([venv_python(), "scripts/generate_report.py"])


@target("end-to-end acceptance test in a clean, isolated stack (stop the main stack first: down)")
def acceptance(args):
    images(args)
    run([venv_python(), "-m", "pytest", "tests/acceptance", "-m", "acceptance", "-s", "-q"])


LIVE_SWITCH = ("from market_pipeline.config.settings import load_settings; "
               "from market_pipeline.control.jobs import JobBoard; "
               "JobBoard.from_settings(load_settings().redis).set_live({})")


@target("switch on the delayed Yahoo 1-minute feed (same as the toggle in the dashboard)")
def live(args):
    need_docker()
    run(COMPOSE + ["exec", "-T", "ops-worker", "python", "-c", LIVE_SWITCH.format(True)])


@target("switch off the delayed Yahoo 1-minute feed")
def live_stop(args):
    need_docker()
    run(COMPOSE + ["exec", "-T", "ops-worker", "python", "-c", LIVE_SWITCH.format(False)])


@target("list targets")
def help(args):  # noqa: A001 - mirrors `make help`
    width = max(map(len, TARGETS))
    for name, (_, text) in TARGETS.items():
        print(f"{name.ljust(width)}  {text}")


def main(argv=None):
    ap = argparse.ArgumentParser(description="Cross-platform task runner (python dev.py help lists targets).")
    ap.add_argument("target", nargs="?", default="help", choices=sorted(TARGETS))
    ap.add_argument("--rate", type=int, help="events/s for replay / replay-sample (0 = max; default RATE env or 200)")
    args = ap.parse_args(argv)
    TARGETS[args.target][0](args)


if __name__ == "__main__":
    main()
