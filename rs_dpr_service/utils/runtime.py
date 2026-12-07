# Copyright 2023-2026 Airbus, CS Group
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Runtime helpers shared by the standalone runner and Dask conversion."""

import os
import signal
from pathlib import Path

CGROUP_MEMORY_LIMIT_FILES = ("/sys/fs/cgroup/memory.max", "/sys/fs/cgroup/memory/memory.limit_in_bytes")
_CGROUP_V1_NO_LIMIT = 2**60

# Mapping files contain regex escapes evaluated by EOPF with ast.literal_eval.
EOPF_IGNORED_WARNINGS = "ignore:invalid escape sequence:SyntaxWarning"


def ignore_eopf_warnings(env: dict[str, str]) -> dict[str, str]:
    """Hide noisy EOPF mapping warnings without replacing existing filters."""
    env["PYTHONWARNINGS"] = ",".join(filter(None, (env.get("PYTHONWARNINGS"), EOPF_IGNORED_WARNINGS)))
    return env


def format_bytes(size: float) -> str:
    """Return a human-readable size."""
    for unit in ("B", "KiB", "MiB", "GiB"):
        if abs(size) < 1024:
            return f"{size:.1f} {unit}"
        size /= 1024
    return f"{size:.1f} TiB"


def describe_exit_code(returncode: int, pod_name: str = "dask worker") -> str:
    """Describe a subprocess status, including probable causes for fatal signals."""
    if returncode < 0:
        signum = -returncode
    elif 128 < returncode < 128 + signal.NSIG:
        signum = returncode - 128
    else:
        return f"exit code {returncode}"
    try:
        name = signal.Signals(signum).name
    except ValueError:
        name = f"signal {signum}"
    description = f"killed by {name} (exit code {returncode})"
    if signum == signal.SIGKILL:
        description += (
            f": probably out of memory (killed by the Linux OOM killer when the {pod_name} pod exceeds its memory "
            "limit), or forced termination"
        )
    elif signum == signal.SIGTERM:
        description += f": terminated from outside, e.g. the {pod_name} pod was evicted or deleted"
    elif signum == signal.SIGSEGV:
        description += ": segmentation fault, crash in native code"
    return description


def get_memory_limit() -> int | None:
    """Read the container memory limit from cgroup v2 or v1, if available."""
    for path in CGROUP_MEMORY_LIMIT_FILES:
        try:
            value = Path(path).read_text(encoding="utf-8").strip()
        except OSError:
            continue
        if value == "max":
            return None
        try:
            limit = int(value)
        except ValueError:
            continue
        return limit if limit < _CGROUP_V1_NO_LIMIT else None
    return None


def copy_environment(caller_env: dict[str, str], keys: list[str]):
    """Copy selected service variables and all OpenTelemetry variables."""
    for key in keys:
        if value := caller_env.get(key):
            os.environ[key] = value
    for key, value in caller_env.items():
        if key.startswith("OTEL_"):
            os.environ[key] = value


def set_aws_env():
    """Configure AWS clients from the service's S3 credentials."""
    os.environ["AWS_ACCESS_KEY_ID"] = os.environ["S3_ACCESSKEY"]
    os.environ["AWS_SECRET_ACCESS_KEY"] = os.environ["S3_SECRETKEY"]
    os.environ["AWS_ENDPOINT_URL_S3"] = os.environ["S3_ENDPOINT"]
    os.environ["AWS_DEFAULT_REGION"] = os.environ["S3_REGION"]
    os.environ["AWS_DEFAULT_OUTPUT"] = "json"
    if os.environ["S3_ENDPOINT"].startswith("http://"):
        os.environ["AWS_ALLOW_HTTP"] = "true"
    else:
        os.environ.pop("AWS_ALLOW_HTTP", None)
