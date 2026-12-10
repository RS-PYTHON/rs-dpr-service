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

"""Tests for the standalone CPM conversion Job."""

import json
import os
import signal
import subprocess
import sys
import time
from pathlib import Path

import pytest

from rs_dpr_service.runner import conversion_runner


@pytest.fixture(name="conversion_env")
def conversion_env_fixture(monkeypatch, tmp_path):
    """Configure a conversion without requiring Kubernetes or S3 credentials."""
    monkeypatch.setenv("JOB_ID", "conversion-test")
    monkeypatch.setenv("INPUT_SAFE_PATH", "s3://in/product.SAFE.zip")
    monkeypatch.setenv("OUTPUT_ZARR_DIR_PATH", "s3://out/zarr/")
    monkeypatch.setattr(conversion_runner, "RESULT_PATH", tmp_path / "result")


@pytest.mark.usefixtures("conversion_env")
@pytest.mark.parametrize("zarr_format", [None, "3"])
def test_main_persists_exact_conversion_result(mocker, monkeypatch, zarr_format):
    """Keep naming, Zarr format and all optional result fields unchanged."""
    if zarr_format is None:
        monkeypatch.delenv("ZARR_FORMAT", raising=False)
    else:
        monkeypatch.setenv("ZARR_FORMAT", zarr_format)
    result = json.dumps(
        {
            "message": "Conversion finished",
            "eopf_version": "3.1",
            "safe_uri": "s3://in/product.SAFE.zip",
            "zarr_uri": "s3://out/zarr/product.zarr",
            "product_format": "s1ard-1.2.0",
            "warning": "Compatibility",
        },
    )
    convert = mocker.patch.object(conversion_runner, "convert_safe_to_zarr", return_value=result)

    conversion_runner.main()

    convert.assert_called_once_with(
        {
            "safe_uri": "s3://in/product.SAFE.zip",
            "zarr_uri": "s3://out/zarr/product.zarr",
            "zarr_format": int(zarr_format or "2"),
        },
        job_id="conversion-test",
        handle_sigterm=True,
    )
    assert conversion_runner.RESULT_PATH.read_text(encoding="utf-8") == result


@pytest.mark.usefixtures("conversion_env")
@pytest.mark.parametrize("result", ["[]", '{"broken"'])
def test_main_rejects_untransportable_results(mocker, result):
    """Never let Kubernetes truncate a result and report conversion success."""
    mocker.patch.object(conversion_runner, "convert_safe_to_zarr", return_value=result)
    with pytest.raises(ValueError):
        conversion_runner.main()
    assert not conversion_runner.RESULT_PATH.exists()


@pytest.mark.usefixtures("conversion_env")
@pytest.mark.parametrize("result_bytes", [4096, 4097])
def test_result_limit_is_enforced_in_utf8_bytes(mocker, result_bytes):
    """Accept the exact Kubernetes limit and reject even one byte more."""
    data = {
        "message": "Conversion finished",
        "eopf_version": "3.1",
        "safe_uri": "input",
        "zarr_uri": "output",
        "warning": "",
    }
    padding = result_bytes - len(json.dumps(data, ensure_ascii=False).encode("utf-8"))
    data["warning"] = "\u00e9" * (padding // 2) + "x" * (padding % 2)
    result = json.dumps(data, ensure_ascii=False)
    assert len(result.encode("utf-8")) == result_bytes
    mocker.patch.object(conversion_runner, "convert_safe_to_zarr", return_value=result)

    if result_bytes > 4096:
        with pytest.raises(ValueError, match="4096 bytes"):
            conversion_runner.main()
        assert not conversion_runner.RESULT_PATH.exists()
    else:
        conversion_runner.main()
        assert conversion_runner.RESULT_PATH.read_text(encoding="utf-8") == result


@pytest.mark.usefixtures("conversion_env")
def test_main_propagates_conversion_failure(mocker):
    """A failed subprocess must fail the Job without writing a success result."""
    mocker.patch.object(conversion_runner, "convert_safe_to_zarr", side_effect=RuntimeError("conversion failed"))
    with pytest.raises(RuntimeError, match="conversion failed"):
        conversion_runner.main()
    assert not conversion_runner.RESULT_PATH.exists()


@pytest.mark.parametrize("outcome", ["success", "failure", "sigterm"])
def test_standalone_conversion_subprocess_lifecycle(tmp_path, outcome):
    """Exercise result transport, errors and cancellation through a real child process."""
    fake_eopf = tmp_path / "eopf"
    (fake_eopf / "store").mkdir(parents=True)
    (fake_eopf / "__init__.py").write_text('__version__ = "test"\n', encoding="utf-8")
    (fake_eopf / "store" / "__init__.py").touch()
    ready = tmp_path / "child-pid"
    (fake_eopf / "store" / "convert.py").write_text(
        "import os, time\nfrom pathlib import Path\n"
        "def convert(*args, **kwargs):\n"
        "    assert kwargs['stage_source'] and kwargs['stage_target']\n"
        "    assert kwargs['target_store_kwargs']['zarr_format'] == 3\n"
        "    assert os.environ['DASK_NUM_WORKERS'] == '1'\n"
        f"    Path({str(ready)!r}).write_text(str(os.getpid()))\n"
        "    if os.environ['TEST_OUTCOME'] == 'sigterm':\n        time.sleep(60)\n"
        "    elif os.environ['TEST_OUTCOME'] == 'failure':\n        raise RuntimeError('converter error')\n",
        encoding="utf-8",
    )
    result_path = tmp_path / "result"
    code = (
        "from pathlib import Path\n"
        "from rs_dpr_service.runner import conversion_runner\n"
        f"conversion_runner.RESULT_PATH = Path({str(result_path)!r})\n"
        "conversion_runner.main()\n"
    )
    env = {
        **os.environ,
        "PYTHONPATH": f"{tmp_path}{os.pathsep}{Path(conversion_runner.__file__).parents[2]}",
        "JOB_ID": "cancel-test",
        "INPUT_SAFE_PATH": "s3://in/product.SAFE",
        "OUTPUT_ZARR_DIR_PATH": "s3://out/zarr",
        "S3_ACCESSKEY": "test",
        "S3_SECRETKEY": "test",
        "S3_ENDPOINT": "https://s3.test",
        "S3_REGION": "test",
        "ZARR_FORMAT": "3",
        "DASK_NUM_WORKERS": "1",
        "TEST_OUTCOME": outcome,
    }
    with subprocess.Popen(
        [sys.executable, "-c", code],
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
    ) as proc:
        try:
            if outcome == "sigterm":
                deadline = time.monotonic() + 30
                while not ready.exists() and proc.poll() is None and time.monotonic() < deadline:
                    time.sleep(0.05)
                assert ready.exists(), "Conversion subprocess did not become ready"
                proc.send_signal(signal.SIGTERM)
            output, _ = proc.communicate(timeout=30)
            if outcome == "success":
                assert proc.returncode == 0, output
                assert json.loads(result_path.read_text(encoding="utf-8")) == {
                    "message": "Conversion finished",
                    "eopf_version": "test",
                    "safe_uri": "s3://in/product.SAFE",
                    "zarr_uri": "s3://out/zarr/product.zarr",
                }
            else:
                assert proc.returncode != 0
                assert ("killed by SIGTERM" if outcome == "sigterm" else "converter error") in output
                assert not result_path.exists()
            assert not Path(f"/proc/{ready.read_text(encoding='utf-8')}").exists()
        finally:
            if proc.poll() is None:
                proc.kill()
                proc.communicate(timeout=10)
