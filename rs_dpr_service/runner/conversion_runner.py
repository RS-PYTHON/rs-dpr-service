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

"""Run a SAFE to Zarr conversion locally in its dedicated CPM Kubernetes Job."""

import json
import logging
import os
import signal
import subprocess
import sys
import tempfile
from pathlib import Path

from rs_dpr_service.runner.eopf_runner import (
    format_output_tail,
    forward_subprocess_output,
    log_driver_resources,
)
from rs_dpr_service.utils.runtime import describe_exit_code, ignore_eopf_warnings

RESULT_PATH = Path("/dev/termination-log")
MAX_RESULT_BYTES = 4096


def convert_safe_to_zarr(cfg: dict, job_id: str) -> str:
    """Run the converter and return its result separately from its logs."""
    env = ignore_eopf_warnings(os.environ.copy())
    # Each measurement TIFF can occupy several GiB; do not load several by default.
    env.setdefault("DASK_NUM_WORKERS", "1")
    log_driver_resources(job_id, tempfile.gettempdir())
    cancelled = False

    # A file, unlike an unread pipe, cannot block the child when a result exceeds the pipe buffer.
    with tempfile.TemporaryFile(mode="w+", encoding="utf-8") as result_file:
        cmd = [sys.executable, "-m", "rs_dpr_service.safe_to_zarr", json.dumps(cfg), str(result_file.fileno())]
        logging.getLogger(__name__).info(f"[JOB:{job_id}] Start the SAFE to Zarr conversion of {cfg['safe_uri']!r}")
        with subprocess.Popen(  # nosec B603
            cmd,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            env=env,
            pass_fds=(result_file.fileno(),),
        ) as proc:

            def terminate(_signum, _frame):
                nonlocal cancelled
                cancelled = True
                if proc.poll() is None:
                    try:
                        proc.terminate()
                    except ProcessLookupError:
                        pass

            previous = signal.signal(signal.SIGTERM, terminate)
            try:
                tail = forward_subprocess_output(proc, job_id)
                returncode = proc.wait()
            finally:
                signal.signal(signal.SIGTERM, previous)

        if cancelled:
            raise RuntimeError(f"Conversion cancelled by the user.{format_output_tail(tail)}")
        if returncode != 0:
            raise RuntimeError(f"Conversion failed: {describe_exit_code(returncode)}.{format_output_tail(tail)}")
        result_file.seek(0)
        result = result_file.read().strip()
    if not result:
        raise RuntimeError(f"Conversion failed: no result written.{format_output_tail(tail)}")
    return result


def main():
    """Run the converter and persist its result before exiting successfully."""
    logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(name)s - %(levelname)s - %(message)s")
    safe_uri = os.environ["INPUT_SAFE_PATH"]
    basename = safe_uri.rsplit("/", 1)[-1].split(".", 1)[0]
    cfg = {
        "safe_uri": safe_uri,
        "zarr_uri": f"{os.environ['OUTPUT_ZARR_DIR_PATH'].rstrip('/')}/{basename}.zarr",
        "zarr_format": int(os.environ.get("ZARR_FORMAT", "2")),
    }
    if cfg["zarr_format"] not in (2, 3):
        raise ValueError("zarr_format must be 2 or 3")
    result = convert_safe_to_zarr(cfg, job_id=os.environ["JOB_ID"])
    if not isinstance(json.loads(result), dict):
        raise ValueError("Conversion returned an invalid result")
    # Kubernetes truncates larger termination messages, so never report an incomplete result as success.
    if len(result.encode("utf-8")) > MAX_RESULT_BYTES:
        raise ValueError("Conversion result exceeds the Kubernetes termination message limit of 4096 bytes")
    RESULT_PATH.write_text(result, encoding="utf-8")


if __name__ == "__main__":
    main()
