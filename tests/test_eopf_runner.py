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

"""Tests for the standalone EOPF driver."""

import os
import shutil
import signal
import subprocess
import sys
import time
import types
from pathlib import Path

import pytest
import yaml

from rs_dpr_service.runner import eopf_runner


def test_runner_imports_from_image_subset_without_service(tmp_path):
    root = Path(eopf_runner.__file__).parents[1]
    for relative in (
        "__init__.py",
        "runner/__init__.py",
        "runner/eopf_runner.py",
        "utils/__init__.py",
        "utils/settings.py",
        "utils/logging.py",
        "utils/init_opentelemetry.py",
        "utils/probes.py",
    ):
        destination = tmp_path / "rs_dpr_service" / relative
        destination.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(root / relative, destination)
    code = f"""
import os
import sys
sys.path = [{str(tmp_path)!r}] + [
    path for path in sys.path if os.path.realpath(path or ".") != {str(root.parent)!r}
]
import rs_dpr_service.runner.eopf_runner as runner
assert runner.__file__.startswith({str(tmp_path)!r})
assert 'rs_dpr_service.main' not in sys.modules
assert 'psycopg2' not in sys.modules
assert 'eopf' not in sys.modules
"""
    subprocess.run([sys.executable, "-I", "-c", code], check=True, cwd=tmp_path)


@pytest.fixture
def runner_env(monkeypatch):
    """Provide the variables supplied to a driver Job."""
    values = {
        "JOB_ID": "job-1",
        "PROCESSOR_NAME": "mockup",
        "S3_CONFIG_DIR": "s3://bucket/config",
        "PAYLOAD_SUBPATH": "payload.yaml",
        "S3_REPORT_DIR": "s3://bucket/reports",
        "S3_ACCESSKEY": "access",
        "S3_SECRETKEY": "secret",
        "S3_ENDPOINT": "https://s3.test",
        "S3_REGION": "test",
        "DASK_GATEWAY_ADDRESS": "https://gateway.test",
        "DASK_CLUSTER_INSTANCE": "processing.cluster",
        "DASK_CLUSTER_LABEL": "cluster",
        "JUPYTERHUB_API_TOKEN": "token",
    }
    for key, value in values.items():
        monkeypatch.setenv(key, value)
    monkeypatch.setattr(eopf_runner.settings, "LOCAL_MODE", False)
    return values


def test_main_passes_job_configuration_to_caller(runner_env, mocker, monkeypatch):
    caller = mocker.patch.object(eopf_runner, "ProcessorCaller")
    monkeypatch.setenv("EXPERIMENTAL_CONFIG", '{"local_files": {"local_dir": "/data"}}')

    eopf_runner.main()

    kwargs = caller.call_args.kwargs
    assert kwargs["job_id"] == runner_env["JOB_ID"]
    assert kwargs["cluster_info"].cluster_instance == runner_env["DASK_CLUSTER_INSTANCE"]
    assert kwargs["cluster_info"].jupyter_token == runner_env["JUPYTERHUB_API_TOKEN"]
    assert kwargs["data"] == {
        "s3_config_dir": runner_env["S3_CONFIG_DIR"],
        "payload_subpath": runner_env["PAYLOAD_SUBPATH"],
        "s3_report_dir": runner_env["S3_REPORT_DIR"],
        "experimental_config": {"local_files": {"local_dir": "/data"}},
    }
    caller.return_value.run_processor.assert_called_once_with()


def test_main_rejects_missing_environment_before_starting(runner_env, monkeypatch, mocker):
    monkeypatch.delenv("DASK_CLUSTER_INSTANCE")
    caller = mocker.patch.object(eopf_runner, "ProcessorCaller")

    with pytest.raises(ValueError, match="DASK_CLUSTER_INSTANCE"):
        eopf_runner.main()
    caller.assert_not_called()


def test_main_accepts_local_gateway_credentials_without_jupyter_token(runner_env, monkeypatch, mocker):
    monkeypatch.setattr(eopf_runner.settings, "LOCAL_MODE", True)
    monkeypatch.delenv("JUPYTERHUB_API_TOKEN")
    monkeypatch.setenv("LOCAL_DASK_USERNAME", "local-user")
    monkeypatch.setenv("LOCAL_DASK_PASSWORD", "local-password")
    caller = mocker.patch.object(eopf_runner, "ProcessorCaller")

    eopf_runner.main()

    caller.return_value.run_processor.assert_called_once_with()
    monkeypatch.delenv("LOCAL_DASK_PASSWORD")
    with pytest.raises(ValueError, match="LOCAL_DASK_PASSWORD"):
        eopf_runner.main()


def test_main_prepares_local_payload_and_runs_eopf(runner_env, monkeypatch, mocker, tmp_path, caplog):
    mocker.patch.dict(os.environ, dict(os.environ), clear=True)
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("S3_CONFIG_DIR", str(tmp_path))
    monkeypatch.setenv("S3_REPORT_DIR", str(tmp_path))
    monkeypatch.setenv("PATH", f"{tmp_path}{os.pathsep}{os.environ['PATH']}")
    mocker.patch.object(eopf_runner, "init_traces")
    mocker.patch.dict(sys.modules, {"eopf": types.SimpleNamespace(__version__="3.0.0")})
    payload = tmp_path / "payload.yaml"
    payload.write_text(
        yaml.safe_dump(
            {
                "io": {
                    "input_products": [
                        {
                            "reader_params": {
                                "storage_options": {
                                    "key": "input-access",
                                    "secret": "input-secret",
                                    "client_kwargs": {"endpoint_url": "https://input.test", "region_name": "test"},
                                },
                            },
                        },
                    ],
                },
            },
        ),
        encoding="utf-8",
    )
    executable = tmp_path / "eopf_otel"
    executable.write_text(
        f"#!{sys.executable}\nimport sys\nprint('simulated EOPF processing')\nassert sys.argv[1:3] == "
        "['trigger', 'local']\n",
        encoding="utf-8",
    )
    executable.chmod(0o700)

    eopf_runner.main()

    config = yaml.safe_load(payload.read_text(encoding="utf-8"))
    cluster = config["context_managers"][0]["parameters"]["cluster_config"]
    assert cluster["reuse_cluster"] == runner_env["DASK_CLUSTER_INSTANCE"]
    assert cluster["auth"]["api_token"] == runner_env["JUPYTERHUB_API_TOKEN"]
    assert payload.stat().st_mode & 0o777 == 0o600
    assert "simulated EOPF processing" in (tmp_path / "reports" / "payload.processor.log").read_text()
    assert "input-secret" not in caplog.text
    assert runner_env["JUPYTERHUB_API_TOKEN"] not in caplog.text


def test_masked_storage_options_fail_before_processor_starts(runner_env, monkeypatch, mocker, tmp_path):
    mocker.patch.dict(os.environ, dict(os.environ), clear=True)
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("S3_CONFIG_DIR", str(tmp_path))
    monkeypatch.setenv("S3_REPORT_DIR", str(tmp_path))
    mocker.patch.object(eopf_runner, "init_traces")
    mocker.patch.dict(sys.modules, {"eopf": types.SimpleNamespace(__version__="3.0.0")})
    (tmp_path / "payload.yaml").write_text(
        yaml.safe_dump({"io": {"output_products": [{"writer_params": {"storage_options": {"secret": "********"}}}]}}),
        encoding="utf-8",
    )
    start = mocker.patch.object(eopf_runner.ProcessorCaller, "trigger")

    with pytest.raises(ValueError, match="masked S3"):
        eopf_runner.main()
    start.assert_not_called()


def test_finalize_propagates_report_upload_failure(mocker):
    caller = mocker.Mock()
    caller.s3 = mocker.Mock()
    caller.s3._fs.put.side_effect = OSError("upload failed")
    caller.s3_report_dir = "s3://bucket/reports"
    caller.local_report_dir = "/reports"
    caller.job_id = "job-1"

    with pytest.raises(OSError, match="upload failed"):
        eopf_runner.ProcessorCaller.finalize(caller)


def test_sigterm_reaches_eopf_and_cannot_report_success(tmp_path):
    ready = tmp_path / "ready"
    child_stopped = tmp_path / "stopped"
    script = """
import os
import signal
import sys
from pathlib import Path
from rs_dpr_service.runner import eopf_runner

runner = eopf_runner.ProcessorCaller(
    caller_env={}, span_context=None, dask_gateway_address="gateway",
    cluster_info=eopf_runner.ClusterInfo("", "gateway", "cluster", "instance"),
    processor_name="mockup", job_id="test", data={},
)
runner.copy_caller_env = lambda: None
eopf_runner.init_traces = lambda: None
def initialize():
    runner.working_dir = sys.argv[1]
    runner.log_path = str(Path(sys.argv[1]) / "processor.log")
    runner.command = [
        sys.executable, "-u", "-c",
        "import pathlib,signal,sys,time; "
        "signal.signal(signal.SIGTERM, lambda *_: (pathlib.Path(sys.argv[2]).touch(), sys.exit(0))); "
        "pathlib.Path(sys.argv[1]).touch(); time.sleep(60)",
        sys.argv[2], sys.argv[3],
    ]
runner.init = initialize
runner.finalize = lambda upload_outputs=True: {}
runner.run_processor()
"""
    proc = subprocess.Popen(
        [sys.executable, "-c", script, str(tmp_path), str(ready), str(child_stopped)],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        deadline = time.monotonic() + 15
        while not ready.exists() and proc.poll() is None and time.monotonic() < deadline:
            time.sleep(0.05)
        assert ready.exists(), "EOPF subprocess did not start"
        proc.send_signal(signal.SIGTERM)
        _, stderr = proc.communicate(timeout=10)
        assert child_stopped.exists(), "SIGTERM was not forwarded"
        assert proc.returncode != 0
        assert "cancelled by the user" in stderr
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.communicate()
