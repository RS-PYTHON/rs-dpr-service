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
from pathlib import Path

from rs_dpr_service.dask.call_dask import convert_safe_to_zarr

RESULT_PATH = Path("/dev/termination-log")
MAX_RESULT_BYTES = 4096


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
    result = convert_safe_to_zarr(cfg, job_id=os.environ["JOB_ID"], handle_sigterm=True)
    if not isinstance(json.loads(result), dict):
        raise ValueError("Conversion returned an invalid result")
    # Kubernetes truncates larger termination messages, so never report an incomplete result as success.
    if len(result.encode("utf-8")) > MAX_RESULT_BYTES:
        raise ValueError("Conversion result exceeds the Kubernetes termination message limit of 4096 bytes")
    RESULT_PATH.write_text(result, encoding="utf-8")


if __name__ == "__main__":
    main()
