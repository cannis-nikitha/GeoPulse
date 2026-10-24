"""
GeoPulse job control: launch and stop real backend processes from the dashboard.

* Spark batch jobs run inside the `spark` Docker Compose service via
  `docker compose exec -T spark spark-submit ...` (blocking, output logged).
* Long-running services (Kafka producer on the host, Structured Streaming
  consumer in the container) are started detached. Their PID, command and log
  path are recorded in outputs/runtime/<name>.json. They are stopped
  gracefully through a stop-flag file (outputs/runtime/<name>.stop) that the
  process polls, with a hard kill as fallback.
"""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

from src import config

CREATE_FLAGS = 0
if os.name == "nt":  # detach from the Streamlit console on Windows
    CREATE_FLAGS = subprocess.CREATE_NEW_PROCESS_GROUP | subprocess.CREATE_NO_WINDOW

SPARK_JOBS = {
    "rdd": "src/spark/spark_rdd_demo.py",
    "sql": "src/spark/spark_sql_demo.py",
    "ml": "src/spark/spark_ml_demo.py",
}


def _now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


# ------------------------------------------------------------------ process helpers

def pid_alive(pid: int | None) -> bool:
    """True if a process with this PID is running. Never signals the process."""
    if not pid:
        return False
    if os.name == "nt":
        import ctypes
        from ctypes import wintypes

        kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
        handle = kernel32.OpenProcess(0x1000, False, int(pid))  # QUERY_LIMITED_INFORMATION
        if not handle:
            return False
        code = wintypes.DWORD()
        ok = kernel32.GetExitCodeProcess(handle, ctypes.byref(code))
        kernel32.CloseHandle(handle)
        return bool(ok) and code.value == 259  # STILL_ACTIVE
    try:
        os.kill(int(pid), 0)
    except OSError:
        return False
    return True


def runtime_file(name: str) -> Path:
    return config.RUNTIME_DIR / f"{name}.json"


def stop_flag(name: str) -> Path:
    return config.RUNTIME_DIR / f"{name}.stop"


def read_runtime(name: str) -> dict | None:
    p = runtime_file(name)
    if not p.exists():
        return None
    try:
        return json.loads(p.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return None


def is_running(name: str) -> bool:
    info = read_runtime(name)
    return bool(info) and pid_alive(info.get("pid"))


def start_process(name: str, cmd: list[str], cwd: Path | None = None) -> dict:
    """Start a detached process, recording PID/log in outputs/runtime/<name>.json."""
    config.ensure_dirs()
    if is_running(name):
        raise RuntimeError(f"{name} is already running (pid {read_runtime(name)['pid']})")
    stop_flag(name).unlink(missing_ok=True)
    log_path = config.LOGS_DIR / f"{name}_{datetime.now().strftime('%Y%m%d_%H%M%S')}.log"
    log_fh = open(log_path, "w", encoding="utf-8")
    env = dict(os.environ, PYTHONUNBUFFERED="1", PYTHONIOENCODING="utf-8")
    proc = subprocess.Popen(cmd, cwd=cwd or config.PROJECT_ROOT, stdin=subprocess.DEVNULL, stdout=log_fh,
                            stderr=subprocess.STDOUT, env=env, creationflags=CREATE_FLAGS)
    info = {"name": name, "pid": proc.pid, "cmd": cmd, "log": config.rel(log_path),
            "started_at_utc": _now()}
    runtime_file(name).write_text(json.dumps(info, indent=2), encoding="utf-8")
    return info


def stop_process(name: str, grace_seconds: float = 20.0, container_pattern: str | None = None) -> str:
    """Request a graceful stop via the stop flag; hard-kill after grace period."""
    info = read_runtime(name)
    if not info or not pid_alive(info.get("pid")):
        stop_flag(name).unlink(missing_ok=True)
        return "not running"
    stop_flag(name).write_text(_now(), encoding="utf-8")
    deadline = time.time() + grace_seconds
    while time.time() < deadline:
        if not pid_alive(info["pid"]):
            stop_flag(name).unlink(missing_ok=True)
            return "stopped gracefully"
        time.sleep(0.5)
    if container_pattern:  # the real work runs inside the container
        subprocess.run(["docker", "compose", "exec", "-T", config.SPARK_COMPOSE_SERVICE,
                        "pkill", "-f", container_pattern], cwd=config.PROJECT_ROOT,
                       capture_output=True, timeout=30)
    if os.name == "nt":
        subprocess.run(["taskkill", "/PID", str(info["pid"]), "/T", "/F"], capture_output=True)
    else:
        os.kill(info["pid"], 9)
    stop_flag(name).unlink(missing_ok=True)
    return "killed after grace period"


# ------------------------------------------------------------------ docker / spark

def docker_cli_available() -> bool:
    return shutil.which("docker") is not None


def container_state(container: str) -> str | None:
    """Docker container state ('running', 'exited', ...) or None if unavailable."""
    if not docker_cli_available():
        return None
    try:
        out = subprocess.run(["docker", "inspect", "-f", "{{.State.Status}}", container],
                             capture_output=True, text=True, timeout=10)
    except (OSError, subprocess.TimeoutExpired):
        return None
    return out.stdout.strip() if out.returncode == 0 else None


def spark_submit_cmd(script: str, *args: str, master: str = "local[*]", driver_memory: str = "3g",
                     extra_conf: dict | None = None) -> list[str]:
    """spark-submit inside the spark container. master: local[*] | local[N] | spark://spark-master:7077"""
    conf = ["--conf", "spark.ui.showConsoleProgress=false"]
    for k, v in (extra_conf or {}).items():
        conf += ["--conf", f"{k}={v}"]
    return ["docker", "compose", "exec", "-T", config.SPARK_COMPOSE_SERVICE,
            "spark-submit", "--master", master, "--driver-memory", driver_memory, *conf, script, *args]


def run_spark_job(job: str, *args: str, timeout: int = 1800) -> dict:
    """Run a Spark batch job in the container (blocking). Returns status + log path."""
    config.ensure_dirs()
    script = SPARK_JOBS[job]
    log_path = config.LOGS_DIR / f"spark_{job}_{datetime.now().strftime('%Y%m%d_%H%M%S')}.log"
    t0 = time.time()
    try:
        proc = subprocess.run(spark_submit_cmd(script, *args), cwd=config.PROJECT_ROOT,
                              capture_output=True, text=True, encoding="utf-8",
                              errors="replace", timeout=timeout)
        output, code = proc.stdout + "\n" + proc.stderr, proc.returncode
    except FileNotFoundError:
        output, code = "docker CLI not found on PATH", 127
    except subprocess.TimeoutExpired as exc:
        output, code = f"timed out after {timeout}s\n{exc.stdout or ''}", 124
    log_path.write_text(output, encoding="utf-8")
    return {"job": job, "returncode": code, "ok": code == 0, "seconds": round(time.time() - t0, 1),
            "log": config.rel(log_path), "tail": "\n".join(output.strip().splitlines()[-25:])}


def python_cmd(module: str, *args: str) -> list[str]:
    return [sys.executable, "-m", module, *args]
