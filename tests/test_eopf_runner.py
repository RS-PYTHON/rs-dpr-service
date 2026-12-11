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

import base64
import json
import logging
import os
import shutil
import signal
import subprocess
import sys
import time
import types
from pathlib import Path
from types import SimpleNamespace

import pytest
import yaml
from distributed.diagnostics.plugin import ForwardLoggingPlugin

from rs_dpr_service.runner import eopf_runner

from .conftest import get_cluster_info


def _make_processor_caller(mocker):
    """Create a runner with stubbed storage and a test environment."""
    fake_s3fs = types.ModuleType("s3fs")
    setattr(fake_s3fs, "S3FileSystem", type("S3FileSystem", (), {}))
    mocker.patch.dict(sys.modules, {"s3fs": fake_s3fs})
    return eopf_runner.ProcessorCaller(
        caller_env={
            "S3_ACCESSKEY": "access-key",
            "S3_SECRETKEY": "secret-key",
            "S3_ENDPOINT": "https://s3.test",
            "S3_REGION": "eu-west-1",
            "OTEL_RESOURCE_ATTRIBUTES": "service.name=test",
        },
        span_context=mocker.Mock(),
        dask_gateway_address="http://dask-gateway.test",
        cluster_info=get_cluster_info(),
        processor_name="s1_l0",
        job_id="job-1",
        data={"payload": "value"},
    )


def test_runner_imports_from_image_subset_without_service(tmp_path):
    """Import the packaged runner without the service."""
    root = Path(eopf_runner.__file__).parents[1]
    for relative in (
        "__init__.py",
        "runner/__init__.py",
        "runner/eopf_runner.py",
        "runner/conversion_runner.py",
        "dask/__init__.py",
        "dask/storage_access_check.py",
        "safe_to_zarr.py",
        "s1_slc_s1ard_format.py",
        "utils/__init__.py",
        "utils/settings.py",
        "utils/logging.py",
        "utils/init_opentelemetry.py",
        "utils/probes.py",
        "utils/runtime.py",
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
import rs_dpr_service.runner.conversion_runner as conversion
assert runner.__file__.startswith({str(tmp_path)!r})
assert conversion.__file__.startswith({str(tmp_path)!r})
assert 'rs_dpr_service.main' not in sys.modules
assert 'psycopg2' not in sys.modules
assert 'eopf' not in sys.modules
"""
    subprocess.run([sys.executable, "-I", "-c", code], check=True, cwd=tmp_path)


@pytest.fixture(name="runner_env")
def runner_env_fixture(monkeypatch):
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
        "JUPYTERHUB_API_TOKEN": "token",  # nosec B105: test-only fake token
    }
    for key, value in values.items():
        monkeypatch.setenv(key, value)
    monkeypatch.setattr(eopf_runner.settings, "LOCAL_MODE", False)
    return values


def test_main_passes_job_configuration_to_caller(runner_env, mocker, monkeypatch):
    """Pass the Job configuration to the runner."""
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


@pytest.mark.usefixtures("runner_env")
def test_main_rejects_missing_environment_before_starting(monkeypatch, mocker):
    """Reject missing settings before starting EOPF."""
    monkeypatch.delenv("DASK_CLUSTER_INSTANCE")
    caller = mocker.patch.object(eopf_runner, "ProcessorCaller")

    with pytest.raises(ValueError, match="DASK_CLUSTER_INSTANCE"):
        eopf_runner.main()
    caller.assert_not_called()


@pytest.mark.usefixtures("runner_env")
def test_main_accepts_local_gateway_credentials_without_jupyter_token(monkeypatch, mocker):
    """Accept basic authentication without a JupyterHub token."""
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
    """Prepare the payload and run the EOPF subprocess."""
    mocker.patch.dict(os.environ, dict(os.environ), clear=True)
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("S3_CONFIG_DIR", str(tmp_path))
    monkeypatch.setenv("S3_REPORT_DIR", str(tmp_path))
    monkeypatch.setenv("PATH", f"{tmp_path}{os.pathsep}{os.environ['PATH']}")
    mocker.patch.object(eopf_runner, "init_traces")
    mocker.patch.object(eopf_runner.ProcessorCaller, "_check_worker_storage_access")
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
                                    "secret": "input-secret",  # nosec B105: test-only fake secret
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


@pytest.mark.usefixtures("runner_env")
def test_masked_storage_options_fail_before_processor_starts(monkeypatch, mocker, tmp_path):
    """Reject masked credentials before processing."""
    mocker.patch.dict(os.environ, dict(os.environ), clear=True)
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("S3_CONFIG_DIR", str(tmp_path))
    monkeypatch.setenv("S3_REPORT_DIR", str(tmp_path))
    mocker.patch.object(eopf_runner, "init_traces")
    mocker.patch.dict(sys.modules, {"eopf": types.SimpleNamespace(__version__="3.0.0")})
    storage_options = {"secret": "********"}  # nosec B105 # test-only fake secret
    (tmp_path / "payload.yaml").write_text(
        yaml.safe_dump(
            {"io": {"output_products": [{"writer_params": {"storage_options": storage_options}}]}},
        ),
        encoding="utf-8",
    )
    start = mocker.patch.object(eopf_runner.ProcessorCaller, "trigger")

    with pytest.raises(ValueError, match="masked S3"):
        eopf_runner.main()
    start.assert_not_called()


def test_finalize_propagates_report_upload_failure(mocker):
    """Propagate report upload failures."""
    caller = mocker.Mock()
    filesystem = mocker.Mock()
    filesystem.put.side_effect = OSError("upload failed")
    caller.s3 = SimpleNamespace(_fs=filesystem)
    caller.s3_report_dir = "s3://bucket/reports"
    caller.local_report_dir = "/reports"
    caller.job_id = "job-1"

    with pytest.raises(OSError, match="upload failed"):
        eopf_runner.ProcessorCaller.finalize(caller)


@pytest.mark.parametrize(
    "returncode, cancelled, cause",
    [(1, False, "exit code 1"), (-9, False, "probably out of memory"), (0, True, "cancelled by the user")],
)
def test_eopf_subprocess_reports_failures_and_redacts_logs(mocker, tmp_path, returncode, cancelled, cause):
    """Preserve error diagnostics and redact persisted subprocess output."""
    caller = _make_processor_caller(mocker)
    caller.log_path = str(tmp_path / "eopf.log")
    caller.working_dir = str(tmp_path)
    process = mocker.MagicMock()
    process.__enter__.return_value = process
    process.stdout = ["Reading https://user:fake-key@host/product\n", "failed\n"]

    def finish():
        """Simulate a cancellation arriving while processing."""
        caller.cancelled = cancelled
        return returncode

    process.wait.side_effect = finish
    mocker.patch.object(eopf_runner.subprocess, "Popen", return_value=process)
    log_info = mocker.patch.object(eopf_runner.logger, "info")

    span = mocker.Mock()
    with pytest.raises(RuntimeError, match=cause) as error:
        caller._launch_eopf_subprocess(span, {})  # pylint: disable=protected-access

    assert str(error.value).endswith("Reading https://***@host/product\nfailed")
    assert Path(caller.log_path).read_text(encoding="utf-8") == "Reading https://***@host/product\nfailed\n"
    assert not any("finished successfully" in call.args[0] for call in log_info.call_args_list)


def test_sigterm_reaches_eopf_and_cannot_report_success(tmp_path):
    """Forward SIGTERM and report cancellation as failure."""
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
    with subprocess.Popen(
        [sys.executable, "-c", script, str(tmp_path), str(ready), str(child_stopped)],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    ) as proc:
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


def test_processor_caller_hide_secrets_masks_sensitive_log_values(mocker):
    """Test ProcessorCaller.hide_secrets() masks sensitive values in log payloads."""
    caller = _make_processor_caller(mocker)
    # The log mimics payload/S3 credentials printed by EOPF before being forwarded to our logs.
    log = (
        "{"
        "'key': 'access-key', "
        "'secret': 'secret-key', "
        "'endpoint_url': 'https://s3.test', "
        "'region_name': 'eu-west-1', "
        "'api_token': 'jupyter-token', "
        "'password': 'local-password', "
        "'safe_value': 'visible'"
        "}"
    )

    masked = caller.hide_secrets(log)

    # Sensitive fields should be redacted, while unrelated values stay visible.
    assert "'key': ***" in masked
    assert "'secret': ***" in masked
    assert "'endpoint_url': ***" in masked
    assert "'region_name': ***" in masked
    assert "'api_token': ***" in masked
    assert "'password': ***" in masked
    assert "'safe_value': 'visible'" in masked


@pytest.mark.parametrize(
    "url,expected",
    [
        (
            "https://edh:edh_key_secret@api.earthdatahub.destine.eu/copernicus-dem/GLO-30-v1.zarr",
            "https://***@api.earthdatahub.destine.eu/copernicus-dem/GLO-30-v1.zarr",
        ),
        ("s3://user@bucket/path", "s3://***@bucket/path"),
        ("https://data.earthdatahub.destine.eu/copernicus-dem/GLO-30-v1.zarr", None),
        ("s3://bucket/owner/collection/product.zarr", None),
        ("https://host/path?email=user@example.com", None),
    ],
)
def test_processor_caller_hide_secrets_masks_url_credentials(mocker, url, expected):
    """Test ProcessorCaller.hide_secrets() masks the credentials of URLs, in JSON dumps and in plain log lines."""
    caller = _make_processor_caller(mocker)
    expected = expected or url
    assert caller.hide_secrets(f'"path": "{url}"') == f'"path": "{expected}"'
    assert caller.hide_secrets(f"Reading {url} with dask") == f"Reading {expected} with dask"


@pytest.fixture(name="init_context")
def fixture_init_context(mocker, monkeypatch, tmp_path):
    """Prepare real configuration files and stub only worker storage and payload customization."""
    caller = _make_processor_caller(mocker)
    config_dir = tmp_path / "config"
    payload_dir = config_dir / "nested"
    payload_dir.mkdir(parents=True)
    payload_file = payload_dir / "payload.yaml"
    payload_file.write_text("workflow: []\n", encoding="utf-8")
    reports_dir = payload_dir / "reports"
    reports_dir.mkdir()
    (reports_dir / "old.processor.log").write_text("old report", encoding="utf-8")
    monkeypatch.chdir(tmp_path)
    for key in ("S3_ACCESSKEY", "S3_SECRETKEY", "S3_ENDPOINT", "S3_REGION"):
        monkeypatch.setenv(key, caller.caller_env[key])

    anypath_init = mocker.Mock()
    download = mocker.Mock(return_value=str(config_dir))

    class FakeAnyPath:
        """Model the worker's AnyPath type and its download method."""

        def __init__(self, *args, **kwargs):
            anypath_init(*args, **kwargs)

        def get(self, **kwargs):
            """Return the configured download result without contacting S3."""
            return download(**kwargs)

    file_utils = types.ModuleType("eopf.common.file_utils")
    monkeypatch.setattr(file_utils, "AnyPath", FakeAnyPath, raising=False)
    eopf_module = types.ModuleType("eopf")
    # Older than 3.1.0rc1: the payload validation is skipped
    monkeypatch.setattr(eopf_module, "__version__", "3.0.0", raising=False)
    mocker.patch.dict(
        sys.modules,
        {
            "eopf": eopf_module,
            "eopf.common": types.ModuleType("eopf.common"),
            "eopf.common.file_utils": file_utils,
        },
    )

    def customize(payload_path):
        """Ensure initialization prepares the filesystem before payload customization."""
        assert payload_path == str(payload_file)
        assert Path.cwd() == payload_dir
        assert reports_dir.is_dir()
        assert not list(reports_dir.iterdir())

    customize_payload = mocker.patch.object(caller, "customize_payload_file", side_effect=customize)
    worker_checks = mocker.patch.object(caller, "_check_worker_storage_access")
    caller.data = {
        "s3_config_dir": str(config_dir),
        "payload_subpath": "nested/../nested/payload.yaml",
        "s3_report_dir": "s3://bucket/job-reports",
    }
    return SimpleNamespace(
        caller=caller,
        config_dir=config_dir,
        payload_dir=payload_dir,
        payload_file=payload_file,
        reports_dir=reports_dir,
        eopf_module=eopf_module,
        anypath_class=FakeAnyPath,
        anypath_init=anypath_init,
        download=download,
        customize_payload=customize_payload,
        worker_checks=worker_checks,
    )


@pytest.mark.parametrize(
    "config_source",
    ["local-absolute", "local-relative", "s3-string", "s3-fs-path", "s3-legacy-path", "s3-uppercase"],
)
def test_processor_caller_init_prepares_payload_and_reports(init_context, config_source):
    """Initialize local configurations and all supported EOPF download return formats."""
    ctx = init_context
    caller = ctx.caller
    is_s3 = config_source.startswith("s3")
    if config_source == "local-relative":
        caller.data["s3_config_dir"] = "config"
    elif is_s3:
        caller.data["s3_config_dir"] = "S3://bucket/config" if config_source == "s3-uppercase" else "s3://bucket/config"
        if config_source in ("s3-fs-path", "s3-legacy-path"):
            downloaded_dir = object.__new__(ctx.anypath_class)
            if config_source == "s3-fs-path":
                downloaded_dir.fs_path = str(ctx.config_dir)
                downloaded_dir.path = "must-not-use-legacy-path"
            else:
                downloaded_dir.path = str(ctx.config_dir)
            ctx.download.return_value = downloaded_dir
    caller.s3 = object()

    caller.init()

    if is_s3:
        ctx.anypath_init.assert_called_once_with(
            caller.data["s3_config_dir"],
            key=caller.caller_env["S3_ACCESSKEY"],
            secret=caller.caller_env["S3_SECRETKEY"],
            client_kwargs={
                "endpoint_url": caller.caller_env["S3_ENDPOINT"],
                "region_name": caller.caller_env["S3_REGION"],
            },
        )
        ctx.download.assert_called_once_with(recursive=True)
        assert isinstance(caller.s3, ctx.anypath_class)
    else:
        ctx.anypath_init.assert_not_called()
        ctx.download.assert_not_called()
        assert caller.s3 is None
    assert caller.s3_report_dir == "s3://bucket/job-reports"
    assert caller.working_dir == str(ctx.payload_dir)
    assert caller.local_report_dir == str(ctx.reports_dir)
    assert caller.log_path == str(ctx.reports_dir / "payload.processor.log")
    ctx.customize_payload.assert_called_once_with(str(ctx.payload_file))
    assert caller.command == ["eopf_otel", "trigger", "local", str(ctx.payload_file)]
    assert ctx.payload_file.read_text(encoding="utf-8") == "workflow: []\n"


def test_processor_caller_init_rejects_downloaded_anypath_without_local_path(init_context):
    """A downloaded AnyPath must expose a local filesystem path."""
    ctx = init_context
    ctx.caller.data["s3_config_dir"] = "s3://bucket/config"
    ctx.download.return_value = object.__new__(ctx.anypath_class)

    with pytest.raises(AttributeError, match="neither 'fs_path' nor 'path'"):
        ctx.caller.init()

    ctx.customize_payload.assert_not_called()


def test_processor_caller_init_validates_payload_with_recent_eopf(init_context, mocker):
    """The payload is validated at the preflight level when eopf is 3.1.0rc1 or newer."""
    ctx = init_context
    ctx.eopf_module.__version__ = "3.1.0"
    validate_payload_command = mocker.Mock()
    triggers = types.ModuleType("eopf.cli.cli_triggering_triggers")
    mocker.patch.object(triggers, "validate_payload_command", validate_payload_command, create=True)
    mocker.patch.dict(
        sys.modules,
        {"eopf.cli": types.ModuleType("eopf.cli"), "eopf.cli.cli_triggering_triggers": triggers},
    )
    ctx.caller.s3 = object()

    ctx.caller.init()

    validate_payload_command.main.assert_called_once_with(
        args=[str(ctx.payload_file), "--level", "preflight"],
        standalone_mode=False,
    )


def test_init_checks_driver_storage_before_workers_and_validation(init_context, mocker):
    """Fail before worker submission and preflight when the driver cannot read a product."""
    ctx = init_context
    missing = str(ctx.config_dir / "missing-adf.json")
    ctx.caller.payload_contents = {"io": {"adfs": [{"id": "adf", "path": missing}]}}
    validate = mocker.patch.object(ctx.caller, "_validate_payload")

    with pytest.raises(RuntimeError, match="adf: no file or folder found"):
        ctx.caller.init()

    ctx.worker_checks.assert_not_called()
    validate.assert_not_called()


def test_gateway_driver_does_not_require_worker_temporary_paths(init_context, mocker):
    """Keep worker-only staging paths out of driver checks without changing the payload."""
    ctx = init_context
    staging = str(ctx.config_dir / "worker-only" / "job-id")
    ctx.caller.payload_contents = {
        "workflow": [{"name": "S3L0Processor.1", "parameters": {"temporary_path": staging}}],
    }
    original_workflow = ctx.caller.payload_contents["workflow"]
    disk_check = mocker.patch(
        "rs_dpr_service.dask.storage_access_check._check_disk_write",
        return_value="not mounted in the driver",
    )
    driver_check = mocker.spy(eopf_runner, "check_storage_access")

    ctx.caller.init()

    disk_check.assert_not_called()
    driver_check.assert_called_once_with({"workflow": []}, [], ctx.caller.job_id)
    ctx.worker_checks.assert_called_once_with([])
    assert ctx.caller.payload_contents["workflow"] is original_workflow
    assert original_workflow[0]["parameters"]["temporary_path"] == staging


def test_local_cluster_rejects_unwritable_step_temporary_path(init_context, mocker):
    """LocalCluster tasks use the Job filesystem, so their staging paths must be writable there."""
    ctx = init_context
    ctx.caller.experimental_config = eopf_runner.ExperimentalConfig(local_cluster={"enabled": True})
    ctx.caller.payload_contents = {
        "workflow": [{"name": "S3L0Processor.1", "parameters": {"temporary_path": "/worker-only/job-id"}}],
    }
    mocker.patch(
        "rs_dpr_service.dask.storage_access_check._check_disk_write",
        return_value="not mounted in the driver",
    )
    validate = mocker.patch.object(ctx.caller, "_validate_payload")

    with pytest.raises(RuntimeError, match="S3L0Processor.1.temporary_path: not mounted in the driver"):
        ctx.caller.init()

    ctx.worker_checks.assert_not_called()
    validate.assert_not_called()


@pytest.mark.parametrize("kind", ["product", "general"])
def test_gateway_driver_still_checks_other_output_paths(init_context, mocker, kind):
    """Do not exempt output products or EOPF temporary folders from driver checks."""
    ctx = init_context
    if kind == "product":
        ctx.caller.payload_contents = {"io": {"output_products": [{"id": "out", "path": "/read-only/out"}]}}
    else:
        ctx.caller.payload_contents = {"general_configuration": {"temporary__folder_local": "/read-only/tmp"}}
    mocker.patch(
        "rs_dpr_service.dask.storage_access_check._check_disk_write",
        return_value="not writable",
    )

    with pytest.raises(RuntimeError, match="not writable"):
        ctx.caller.init()

    ctx.worker_checks.assert_not_called()


@pytest.mark.parametrize("local_mode", [False, True])
@pytest.mark.parametrize("worker_failure", [False, True])
def test_init_checks_each_gateway_worker_and_closes_connections(
    init_context,
    mocker,
    monkeypatch,
    local_mode,
    worker_failure,
):
    """Pin checks to every worker and preserve the cluster even when a check fails."""
    from dask_gateway.auth import (  # pylint: disable=import-outside-toplevel
        BasicAuth,
        JupyterHubAuth,
    )

    ctx = init_context
    mocker.stop(ctx.worker_checks)
    monkeypatch.setattr(eopf_runner.settings, "LOCAL_MODE", local_mode)
    monkeypatch.setenv("LOCAL_DASK_USERNAME", "local-user")
    monkeypatch.setenv("LOCAL_DASK_PASSWORD", "test-password")
    gateway_class = mocker.patch("dask_gateway.Gateway")
    gateway = gateway_class.return_value.__enter__.return_value
    cluster = gateway.connect.return_value.__enter__.return_value
    client = cluster.get_client.return_value.__enter__.return_value
    client.scheduler_info.return_value = {"workers": {"worker-a": {}, "worker-b": {}}}
    ctx.caller.payload_contents = {"io": {}}
    validate = mocker.patch.object(ctx.caller, "_validate_payload")
    if worker_failure:
        client.gather.side_effect = RuntimeError("worker disk inaccessible")
        with pytest.raises(RuntimeError, match="worker disk inaccessible"):
            ctx.caller.init()
        validate.assert_not_called()
    else:
        ctx.caller.init()
        validate.assert_called_once()

    auth = gateway_class.call_args.kwargs["auth"]
    assert isinstance(auth, BasicAuth if local_mode else JupyterHubAuth)
    gateway.connect.assert_called_once_with(ctx.caller.cluster_info.cluster_instance, shutdown_on_close=False)
    cluster.get_client.assert_called_once_with(set_as_default=False)
    client.wait_for_workers.assert_called_once_with(1, timeout=60)
    assert client.submit.call_args_list == [
        mocker.call(
            eopf_runner.check_storage_access,
            {"io": {}},
            [],
            ctx.caller.job_id,
            workers=[worker],
            allow_other_workers=False,
            pure=False,
        )
        for worker in ("worker-a", "worker-b")
    ]
    client.gather.assert_called_once()
    cluster.get_client.return_value.__exit__.assert_called_once()
    gateway.connect.return_value.__exit__.assert_called_once()
    gateway_class.return_value.__exit__.assert_called_once()


def test_local_cluster_checks_storage_without_connecting_to_gateway(init_context, mocker):
    """Keep local debugging independent of the Gateway."""
    ctx = init_context
    mocker.stop(ctx.worker_checks)
    ctx.caller.experimental_config = eopf_runner.ExperimentalConfig(local_cluster={"enabled": True})
    gateway = mocker.patch("dask_gateway.Gateway")
    driver_check = mocker.spy(eopf_runner, "check_storage_access")

    ctx.caller.init()

    driver_check.assert_called_once_with({}, [], ctx.caller.job_id)
    gateway.assert_not_called()


@pytest.mark.parametrize("timeout", [False, True])
def test_init_fails_if_gateway_workers_do_not_start(init_context, mocker, timeout):
    """Do not silently skip worker checks on an empty cluster."""
    ctx = init_context
    mocker.stop(ctx.worker_checks)
    gateway = mocker.patch("dask_gateway.Gateway").return_value.__enter__.return_value
    cluster = gateway.connect.return_value.__enter__.return_value
    client = cluster.get_client.return_value.__enter__.return_value
    client.scheduler_info.return_value = {"workers": {}}
    if timeout:
        client.wait_for_workers.side_effect = TimeoutError("No active Dask workers")
    validate = mocker.patch.object(ctx.caller, "_validate_payload")

    expected_error = TimeoutError if timeout else RuntimeError
    with pytest.raises(expected_error, match="No active Dask workers"):
        ctx.caller.init()

    client.submit.assert_not_called()
    validate.assert_not_called()


@pytest.mark.parametrize("missing", [False, True])
def test_storage_checks_execute_on_real_dask_workers(mocker, tmp_path, missing, blockbuster):
    """Execute the packaged check as Dask tasks and propagate actual filesystem failures."""
    from distributed import (  # pylint: disable=import-outside-toplevel
        Client,
        LocalCluster,
    )

    # Dask performs blocking calls in its own event loop.
    blockbuster.deactivate()
    caller = _make_processor_caller(mocker)
    product = tmp_path / "input.txt"
    if not missing:
        product.write_text("test data", encoding="utf-8")
    caller.payload_contents = {
        "io": {"input_products": [{"id": "input", "path": str(product)}]},
        "workflow": [{"name": "S3L0Processor.1", "parameters": {"temporary_path": str(tmp_path / "staging")}}],
    }
    gateway = mocker.patch("dask_gateway.Gateway").return_value.__enter__.return_value
    cluster = gateway.connect.return_value.__enter__.return_value

    with LocalCluster(
        processes=False,
        n_workers=2,
        threads_per_worker=1,
        memory_limit=0,
        dashboard_address=None,
    ) as workers:
        cluster.get_client.side_effect = lambda **kwargs: Client(workers, **kwargs)
        if missing:
            with pytest.raises(RuntimeError, match="input: no file or folder found"):
                caller._check_worker_storage_access([])  # pylint: disable=protected-access
        else:
            caller._check_worker_storage_access([])  # pylint: disable=protected-access


def test_gateway_worker_rejects_unwritable_step_temporary_path(init_context, mocker):
    """The driver skips worker staging, but a worker failure still prevents preflight."""
    ctx = init_context
    mocker.stop(ctx.worker_checks)
    ctx.caller.payload_contents = {
        "workflow": [{"name": "S3L0Processor.1", "parameters": {"temporary_path": "/worker-only/job-id"}}],
    }
    gateway = mocker.patch("dask_gateway.Gateway").return_value.__enter__.return_value
    cluster = gateway.connect.return_value.__enter__.return_value
    client = cluster.get_client.return_value.__enter__.return_value
    client.scheduler_info.return_value = {"workers": {"worker-a": {}}}
    client.submit.side_effect = lambda function, payload, options, job_id, **_kwargs: function(payload, options, job_id)
    disk_check = mocker.patch(
        "rs_dpr_service.dask.storage_access_check._check_disk_write",
        return_value="not mounted on the worker",
    )
    validate = mocker.patch.object(ctx.caller, "_validate_payload")

    with pytest.raises(RuntimeError, match="S3L0Processor.1.temporary_path: not mounted on the worker"):
        ctx.caller.init()

    disk_check.assert_called_once_with("/worker-only/job-id")
    validate.assert_not_called()


@pytest.mark.parametrize("validation_fails", [False, True])
def test_validation_preserves_dask_log_forwarding(init_context, mocker, validation_fails):
    """EOPF logging reconfiguration must not close or remove the worker's forwarding handler."""
    ctx = init_context
    ctx.eopf_module.__version__ = "3.1.0rc2"
    root = logging.getLogger()
    original_handlers = root.handlers[:]
    original_level = root.level
    worker = mocker.Mock()
    plugin = ForwardLoggingPlugin(None, logging.NOTSET, "test-forwarded-logs")
    triggers = types.ModuleType("eopf.cli.cli_triggering_triggers")

    def validate(**_kwargs):
        logging.basicConfig(level=logging.INFO, force=True)
        if validation_fails:
            raise ValueError("Invalid payload")

    mocker.patch.object(triggers, "validate_payload_command", mocker.Mock(main=validate), create=True)
    mocker.patch.dict(
        sys.modules,
        {"eopf.cli": types.ModuleType("eopf.cli"), "eopf.cli.cli_triggering_triggers": triggers},
    )
    try:
        for handler in original_handlers:
            root.removeHandler(handler)
        root.setLevel(logging.DEBUG)
        plugin.setup(worker)
        forwarding_handler = plugin.handler
        assert isinstance(forwarding_handler, logging.Handler)
        close = mocker.spy(forwarding_handler, "close")
        eopf_runner.logger.info("before validation")
        if validation_fails:
            with pytest.raises(ValueError, match="Invalid payload"):
                ctx.caller.init()
        else:
            ctx.caller.init()
        assert root.handlers == [forwarding_handler]
        assert root.level == logging.DEBUG
        close.assert_not_called()
        worker.log_event.reset_mock()
        eopf_runner.logger.info("after validation")
        assert worker.log_event.call_args.args[1]["msg"] == "after validation"
    finally:
        plugin.teardown(worker)
        for handler in root.handlers[:]:
            root.removeHandler(handler)
        for handler in original_handlers:
            root.addHandler(handler)
        root.setLevel(original_level)


def test_processor_caller_init_propagates_download_error(init_context):
    """Abort initialization without changing directories or reports when downloading fails."""
    ctx = init_context
    ctx.caller.data["s3_config_dir"] = "s3://bucket/config"
    ctx.download.side_effect = OSError("configuration download failed")
    original_dir = Path.cwd()

    with pytest.raises(OSError, match="configuration download failed"):
        ctx.caller.init()

    assert Path.cwd() == original_dir
    assert (ctx.reports_dir / "old.processor.log").read_text(encoding="utf-8") == "old report"
    ctx.customize_payload.assert_not_called()
    assert ctx.caller.command == []


def test_processor_caller_init_propagates_customization_error(init_context):
    """Do not prepare a processor command if payload customization fails."""
    ctx = init_context
    ctx.customize_payload.side_effect = ValueError("invalid payload")

    with pytest.raises(ValueError, match="invalid payload"):
        ctx.caller.init()

    ctx.customize_payload.assert_called_once_with(str(ctx.payload_file))
    assert ctx.caller.command == []


@pytest.mark.parametrize(
    "endpoint, previous_allow_http, allow_http",
    [
        ("http://seaweedfs-s3:9000", None, "true"),
        # Value left by a previous job with an http endpoint must be removed
        ("https://s3.test", "true", None),
    ],
)
def test_processor_caller_set_aws_env_allows_http_endpoints(
    mocker,
    monkeypatch,
    endpoint,
    previous_allow_http,
    allow_http,
):
    """Test ProcessorCaller.set_aws_env() allows http endpoints for the EOPF obstore uploads."""
    monkeypatch.setenv("S3_ACCESSKEY", "access-key")
    monkeypatch.setenv("S3_SECRETKEY", "secret-key")
    monkeypatch.setenv("S3_ENDPOINT", endpoint)
    monkeypatch.setenv("S3_REGION", "eu-west-1")
    if previous_allow_http:
        monkeypatch.setenv("AWS_ALLOW_HTTP", previous_allow_http)
    else:
        monkeypatch.delenv("AWS_ALLOW_HTTP", raising=False)
    for key in ("AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_ENDPOINT_URL_S3", "AWS_DEFAULT_REGION"):
        monkeypatch.setenv(key, "")
    monkeypatch.delenv("AWS_DEFAULT_OUTPUT", raising=False)

    _make_processor_caller(mocker).set_aws_env()

    assert os.environ["AWS_ENDPOINT_URL_S3"] == endpoint
    assert os.environ.get("AWS_ALLOW_HTTP") == allow_http


@pytest.fixture(name="local_product_context")
def fixture_local_product_context(mocker, tmp_path):
    """Stub worker-only dependencies while keeping local filesystem operations real."""
    caller = _make_processor_caller(mocker)
    caller.experimental_config = eopf_runner.ExperimentalConfig(
        local_files=eopf_runner.ExperimentalConfig.LocalFiles(local_dir=str(tmp_path)),
    )
    filesystem = mocker.Mock()
    filesystem_class = mocker.patch("s3fs.S3FileSystem", return_value=filesystem)
    resolve_env_vars = mocker.Mock(side_effect=lambda product: product.copy())
    env_utils = types.ModuleType("eopf.common.env_utils")
    setattr(env_utils, "resolve_env_vars", resolve_env_vars)
    mocker.patch.dict(
        sys.modules,
        {
            "eopf": types.ModuleType("eopf"),
            "eopf.common": types.ModuleType("eopf.common"),
            "eopf.common.env_utils": env_utils,
        },
    )
    return caller, filesystem_class, resolve_env_vars


def _create_local_product(path, kind):
    """Create existing product variants, including links whose targets must survive."""
    path.parent.mkdir(parents=True, exist_ok=True)
    if kind == "file":
        path.write_text("existing product", encoding="utf-8")
    elif kind == "directory":
        path.mkdir()
        (path / "chunk").write_text("existing chunk", encoding="utf-8")
    elif kind in ("symlink", "broken-symlink"):
        target = path.with_name("link-target")
        if kind == "symlink":
            target.write_text("link target", encoding="utf-8")
        path.symlink_to(target)


def test_handle_local_product_without_experimental_config(local_product_context):
    """Leave the product untouched when experimental configuration is disabled."""
    caller, filesystem_class, resolve_env_vars = local_product_context
    caller.experimental_config = None
    product = {"path": "s3://bucket/product"}

    caller.handle_local_product("input_products", product)

    assert product == {"path": "s3://bucket/product"}
    resolve_env_vars.assert_not_called()
    filesystem_class.assert_not_called()
    assert caller.to_be_uploaded == []


@pytest.mark.parametrize("product", [{}, {"path": None}, {"path": ""}, {"path": "/local/product"}])
def test_handle_local_product_skips_missing_or_local_paths(local_product_context, product):
    """Do not access S3 or rewrite products with missing or already-local paths."""
    caller, filesystem_class, resolve_env_vars = local_product_context
    original = product.copy()

    caller.handle_local_product("input_products", product)

    resolve_env_vars.assert_called_once_with(original)
    filesystem_class.assert_not_called()
    assert product == original
    assert caller.to_be_uploaded == []


@pytest.mark.parametrize("io_key", ["input_products", "adfs"])
@pytest.mark.parametrize("overwrite", [False, True])
@pytest.mark.parametrize("kind", ["absent", "file", "directory", "symlink", "broken-symlink"])
def test_handle_local_product_downloads_inputs(local_product_context, tmp_path, io_key, overwrite, kind):
    """Reuse existing inputs unless overwrite is enabled, and download missing inputs."""
    caller, filesystem_class, _ = local_product_context
    caller.experimental_config.local_files.overwrite_input = overwrite
    local_path = tmp_path / "bucket" / "nested" / "product"
    _create_local_product(local_path, kind)
    storage_options = {"anon": True}
    product = {
        "path": "s3://bucket/nested/product",
        "store_params": {"storage_options": storage_options},
    }
    should_download = overwrite or kind in ("absent", "broken-symlink")

    def download(s3_path, destination, recursive):
        """Check removal and parent creation before simulating an S3 download."""
        assert s3_path == "s3://bucket/nested/product"
        assert destination == local_path
        assert recursive is True
        assert destination.parent.is_dir()
        assert not destination.exists()
        if overwrite:
            assert not destination.is_symlink()

    filesystem = filesystem_class.return_value
    filesystem.get.side_effect = download

    caller.handle_local_product(io_key, product)

    filesystem_class.assert_called_once_with(**storage_options)
    if should_download:
        filesystem.get.assert_called_once_with("s3://bucket/nested/product", local_path, recursive=True)
    else:
        filesystem.get.assert_not_called()
        assert local_path.exists()
    if kind == "symlink":
        assert local_path.with_name("link-target").read_text(encoding="utf-8") == "link target"
    assert product == {"path": str(local_path), "store_params": {"storage_options": storage_options}}
    assert caller.to_be_uploaded == []


@pytest.mark.parametrize("upload", [False, True])
@pytest.mark.parametrize("kind", ["absent", "file", "directory", "symlink", "broken-symlink"])
def test_handle_local_product_removes_outputs_and_schedules_upload(local_product_context, tmp_path, upload, kind):
    """Always remove old outputs and only queue uploads when explicitly enabled."""
    caller, filesystem_class, _ = local_product_context
    caller.experimental_config.local_files.upload_output = upload
    local_path = tmp_path / "bucket" / "product"
    _create_local_product(local_path, kind)
    product = {"path": "s3://bucket/product", "store_params": {"storage_options": {"anon": True}}}

    caller.handle_local_product("output_products", product)

    filesystem_class.assert_called_once_with(anon=True)
    filesystem_class.return_value.get.assert_not_called()
    assert not local_path.exists()
    assert not local_path.is_symlink()
    if kind == "symlink":
        assert local_path.with_name("link-target").read_text(encoding="utf-8") == "link target"
    assert product["path"] == str(local_path)
    expected_uploads = [(filesystem_class.return_value, str(local_path), "s3://bucket/product")] if upload else []
    assert caller.to_be_uploaded == expected_uploads


def test_handle_local_product_rejects_secret_alias(local_product_context):
    """Report unsupported secret aliases before creating an S3 client or changing paths."""
    caller, filesystem_class, _ = local_product_context
    # This is a dummy secret alias, not a credential.
    product = {
        "path": "s3://bucket/product",
        "store_params": {"s3_secret_alias": "bucket-secret"},  # nosec B105
    }

    with pytest.raises(RuntimeError, match="handle bucket credentials from a 'secrets.json' file"):
        caller.handle_local_product("input_products", product)

    filesystem_class.assert_not_called()
    assert product["path"] == "s3://bucket/product"
    assert caller.to_be_uploaded == []


@pytest.mark.parametrize("s3_path", ["s3://bucket/product", "S3://bucket/product", "s3:/bucket/product"])
def test_handle_local_product_uses_resolved_environment(local_product_context, tmp_path, s3_path):
    """Resolve paths and credentials without replacing the original store parameters."""
    caller, filesystem_class, resolve_env_vars = local_product_context
    product = {
        "path": "${PRODUCT_PATH}",
        "store_params": {"storage_options": {"endpoint_url": "${S3_ENDPOINT}"}},
    }
    resolve_env_vars.side_effect = None
    resolve_env_vars.return_value = {
        "path": s3_path,
        "store_params": {"storage_options": {"endpoint_url": "https://s3.test"}},
    }

    caller.handle_local_product("input_products", product)

    resolve_env_vars.assert_called_once_with(product)
    filesystem_class.assert_called_once_with(endpoint_url="https://s3.test")
    filesystem_class.return_value.get.assert_called_once_with(
        s3_path,
        tmp_path / "bucket" / "product",
        recursive=True,
    )
    assert product == {
        "path": str(tmp_path / "bucket" / "product"),
        "store_params": {"storage_options": {"endpoint_url": "${S3_ENDPOINT}"}},
    }


def test_handle_local_product_propagates_download_error(local_product_context):
    """Do not rewrite the payload as if downloading had succeeded when S3 fails."""
    caller, filesystem_class, _ = local_product_context
    filesystem_class.return_value.get.side_effect = OSError("download failed")
    product = {"path": "s3://bucket/product", "store_params": {"storage_options": {}}}

    with pytest.raises(OSError, match="download failed"):
        caller.handle_local_product("input_products", product)

    assert product["path"] == "s3://bucket/product"
    assert caller.to_be_uploaded == []


def test_collect_storage_options_returns_empty_when_no_io_section():
    """Returns an empty list when the payload has no io section."""
    assert not eopf_runner.ProcessorCaller._collect_storage_options({})  # pylint: disable=protected-access


def test_collect_storage_options_gathers_all_sections():
    """Collects storage_options from input_products, output_products, and adfs."""
    so_in = {"key": "k1", "secret": "s1"}  # nosec
    so_out = {"key": "k2", "secret": "s2"}  # nosec
    so_adf = {"key": "k3", "secret": "s3"}  # nosec
    payload = {
        "io": {
            "input_products": [{"reader_params": {"storage_options": so_in}}],
            "output_products": [{"writer_params": {"storage_options": so_out}}],
            "adfs": [{"adf_params": {"storage_options": so_adf}}],
        },
    }
    result = eopf_runner.ProcessorCaller._collect_storage_options(payload)  # pylint: disable=protected-access
    assert result == [so_in, so_out, so_adf]


def test_collect_storage_options_skips_items_without_storage_options():
    """Items whose params dict has no storage_options key are excluded."""
    payload: dict[str, object] = {
        "io": {
            "input_products": [{"reader_params": {}}],
            "output_products": [{"writer_params": {}}],
            "adfs": [{"adf_params": {}}],
        },
    }
    assert not eopf_runner.ProcessorCaller._collect_storage_options(payload)  # pylint: disable=protected-access


def test_collect_storage_options_falls_back_to_store_params():
    """Uses store_params when reader_params / writer_params / adf_params are absent."""
    so = {"key": "k"}
    payload = {
        "io": {
            "input_products": [{"store_params": {"storage_options": so}}],
            "output_products": [{"store_params": {"storage_options": so}}],
            "adfs": [{"store_params": {"storage_options": so}}],
        },
    }
    result = eopf_runner.ProcessorCaller._collect_storage_options(payload)  # pylint: disable=protected-access
    assert result == [so, so, so]


def test_write_secret_conf_files_errors_on_multiple_files(mocker, tmp_path):
    """Logs an error and writes nothing when more than one secret file is requested."""
    caller = _make_processor_caller(mocker)
    error_log = mocker.patch("rs_dpr_service.runner.eopf_runner.logger.error")

    caller.write_secret_conf_files(["a.json", "b.json"], {}, str(tmp_path / "payload.yaml"))

    error_log.assert_called_once()
    assert not list(tmp_path.iterdir())


def test_write_secret_conf_files_warns_when_no_storage_options(mocker, tmp_path):
    """Logs a warning and writes nothing when the payload contains no storage_options."""
    caller = _make_processor_caller(mocker)
    warn_log = mocker.patch("rs_dpr_service.runner.eopf_runner.logger.warning")

    caller.write_secret_conf_files(["secrets.json"], {}, str(tmp_path / "payload.yaml"))

    warn_log.assert_called_once()
    assert not (tmp_path / "secrets.json").exists()


def test_write_secret_conf_files_errors_on_multiple_credential_sets(mocker, tmp_path):
    """Logs an error and writes nothing when differing credentials are found across products."""
    caller = _make_processor_caller(mocker)
    payload = {
        "io": {
            "input_products": [
                {
                    "reader_params": {
                        "storage_options": {
                            "key": "k1",
                            "secret": "s1",  # nosec
                            "client_kwargs": {"endpoint_url": "u1", "region_name": "r1"},
                        },
                    },
                },
                {
                    "reader_params": {
                        "storage_options": {
                            "key": "k2",
                            "secret": "s2",  # nosec
                            "client_kwargs": {"endpoint_url": "u2", "region_name": "r2"},
                        },
                    },
                },
            ],
        },
    }
    error_log = mocker.patch("rs_dpr_service.runner.eopf_runner.logger.error")

    caller.write_secret_conf_files(["secrets.json"], payload, str(tmp_path / "payload.yaml"))

    error_log.assert_called_once()
    assert not (tmp_path / "secrets.json").exists()


def test_write_secret_conf_files_nominal(mocker, tmp_path):
    """Writes secrets.json with the correct structure when all credentials are identical."""
    caller = _make_processor_caller(mocker)
    creds = {
        "key": "mykey",
        "secret": "mysecret",  # nosec
        "client_kwargs": {"endpoint_url": "https://s3.test", "region_name": "eu-west"},
    }
    payload = {
        "io": {
            "input_products": [{"reader_params": {"storage_options": creds}}],
            "output_products": [{"writer_params": {"storage_options": creds}}],
            "adfs": [{"adf_params": {"storage_options": creds}}],
        },
    }

    caller.write_secret_conf_files(["secrets.json"], payload, str(tmp_path / "payload.yaml"))

    secrets_path = tmp_path / "secrets.json"
    assert secrets_path.exists()
    assert json.loads(secrets_path.read_text(encoding="utf-8")) == {
        "s3": {
            "key": "mykey",
            "secret": "mysecret",  # nosec
            "client_kwargs": {"endpoint_url": "https://s3.test", "region_name": "eu-west"},
        },
    }


def test_write_secret_conf_files_written_next_to_payload(mocker, tmp_path):
    """Secrets file is created in the payload directory, not the process cwd."""
    caller = _make_processor_caller(mocker)
    payload_dir = tmp_path / "subdir"
    payload_dir.mkdir()
    creds = {
        "key": "k",
        "secret": "s",  # nosec
        "client_kwargs": {"endpoint_url": "u", "region_name": "r"},
    }
    payload = {"io": {"input_products": [{"reader_params": {"storage_options": creds}}]}}

    caller.write_secret_conf_files(["secrets.json"], payload, str(payload_dir / "payload.yaml"))

    assert (payload_dir / "secrets.json").exists()
    assert not (tmp_path / "secrets.json").exists()


@pytest.mark.parametrize("params_name", ["reader_params", "store_params"])
def test_payload_s3_secrets_uses_input_credentials(monkeypatch, params_name):
    """The s3input alias uses payload credentials, independent of host credentials."""
    monkeypatch.setenv("S3_ACCESSKEY", "host-key")
    monkeypatch.setenv("S3_SECRETS_JSON_BASE64", "stale")
    # Registered so that the variables set by set_payload_s3_secrets are restored after the test
    for key in ("S3_KEY", "S3_SECRET", "S3_URL", "S3_REGION"):
        monkeypatch.delenv(key, raising=False)
    credential = {
        "key": "payload-key",
        "secret": "payload-secret",  # nosec B105
        "endpoint_url": "https://payload.test",
        "region_name": "gra",
    }
    options = {
        "key": credential["key"],
        "secret": credential["secret"],
        "client_kwargs": {"endpoint_url": credential["endpoint_url"], "region_name": credential["region_name"]},
    }
    payload = {"io": {"input_products": [{params_name: {"storage_options": options}}]}}
    eopf_runner.ProcessorCaller.set_payload_s3_secrets(payload)
    assert json.loads(base64.b64decode(os.environ["S3_SECRETS_JSON_BASE64"])) == {"s3input": credential}
    assert os.environ["S3_KEY"] == credential["key"]
    assert os.environ["S3_SECRET"] == credential["secret"]
    assert os.environ["S3_URL"] == credential["endpoint_url"]
    assert os.environ["S3_REGION"] == credential["region_name"]


def test_payload_s3_secrets_clears_previous_job_credentials(monkeypatch):
    """A payload without input credentials must not reuse a previous job's secrets."""
    monkeypatch.setenv("S3_SECRETS_JSON_BASE64", "stale")
    eopf_runner.ProcessorCaller.set_payload_s3_secrets({})
    assert "S3_SECRETS_JSON_BASE64" not in os.environ


def test_payload_s3_secrets_rejects_ambiguous_inputs(monkeypatch):
    """Different input credentials cannot silently share one alias."""
    monkeypatch.setenv("S3_SECRETS_JSON_BASE64", "stale")
    products = [
        {
            "reader_params": {
                "storage_options": {
                    "key": key,
                    "secret": "secret",  # nosec B105
                    "client_kwargs": {"endpoint_url": "https://payload.test", "region_name": "gra"},
                },
            },
        }
        for key in ("first", "second")
    ]
    with pytest.raises(ValueError, match="Multiple input credential sets"):
        eopf_runner.ProcessorCaller.set_payload_s3_secrets({"io": {"input_products": products}})
    assert "S3_SECRETS_JSON_BASE64" not in os.environ
