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

"""Tests for rs_dpr_service.processors.conversion_processor."""

import asyncio
import json
from types import SimpleNamespace

import pytest
from pygeoapi.util import JobStatus

from rs_dpr_service.processing_job import ProcessingJobError
from rs_dpr_service.processors.conversion_processor import ConversionProcessor

from .conftest import get_cluster_info


def _set_conversion_env(monkeypatch):
    """Set the conversion service environment."""
    monkeypatch.setenv("S3_ACCESSKEY", "access")
    monkeypatch.setenv("S3_SECRETKEY", "secret")
    monkeypatch.setenv("S3_ENDPOINT", "https://s3.test")
    monkeypatch.setenv("S3_REGION", "region")


def _valid_conversion_payload():
    """Return a valid conversion request."""
    return {
        "input_safe_path": "s3://safe-bucket/product.SAFE",
        "output_zarr_dir_path": "s3://zarr-bucket/out/",
    }


def _build_processor(mocker):
    """Create a conversion processor with mocked database access."""
    return ConversionProcessor(db_process_manager=mocker.Mock(), cluster_info=get_cluster_info())


@pytest.mark.parametrize("local_mode", [False, True])
@pytest.mark.parametrize("zarr_format", [2, 3])
def test_execute_runs_conversion_in_cpm_job(mocker, monkeypatch, local_mode, zarr_format):
    """Preserve the complete result and never open a distributed Dask client."""
    _set_conversion_env(monkeypatch)
    monkeypatch.setattr("rs_dpr_service.processors.generic_processor.LOCAL_MODE", local_mode)
    processor = _build_processor(mocker)
    s3_fs = mocker.Mock()
    s3_fs.exists.return_value = True
    s3_fs.open = mocker.mock_open()
    mocker.patch("rs_dpr_service.processors.conversion_processor.fsspec.filesystem", return_value=s3_fs)
    resolve = mocker.patch.object(
        processor.cluster_handler,
        "resolve_cluster",
        return_value=SimpleNamespace(name="cpm-cluster", options={"image": "cpm3:test"}),
    )
    connect = mocker.patch.object(processor.cluster_handler, "setup_dask_connection")
    launcher = mocker.patch("rs_dpr_service.processors.generic_processor.ProcessingJobLauncher").return_value
    launcher.submit.return_value = "dpr-conversion-job"
    result = json.dumps(
        {
            "message": "Conversion finished",
            "safe_uri": "s3://safe-bucket/product.SAFE",
            "zarr_uri": "s3://zarr-bucket/out/product.zarr",
            "eopf_version": "3.1",
            "product_format": "s1ard-1.2.0",
            "warning": "S1 ARD compatibility",
        },
    )
    launcher.wait = mocker.AsyncMock(return_value=result)
    task = mocker.spy(asyncio, "create_task")

    async def execute():
        """Wait for the background monitor in the real event loop."""
        response = await processor.execute({**_valid_conversion_payload(), "zarr_format": zarr_format})
        assert response == ("application/json", {"running": processor.job_logger.job_id})
        await task.spy_return

    asyncio.run(execute())

    resolve.assert_called_once()
    connect.assert_not_called()
    s3_fs.ls.assert_called_once_with("/")
    s3_fs.exists.assert_any_call("safe-bucket/product.SAFE")
    s3_fs.exists.assert_any_call("zarr-bucket")
    s3_fs.open.assert_called_once()
    s3_fs.rm.assert_called_once()
    args = launcher.submit.call_args.args
    assert args[1:3] == ("conversion", "cpm3:test")
    assert args[3]["INPUT_SAFE_PATH"] == "s3://safe-bucket/product.SAFE"
    assert args[3]["OUTPUT_ZARR_DIR_PATH"] == "s3://zarr-bucket/out/"
    assert args[3]["ZARR_FORMAT"] == str(zarr_format)
    assert args[4] == {}  # Conversions do not need Gateway credentials.
    launcher.wait.assert_called_once_with("dpr-conversion-job", processor.job_logger.job_id, conversion=True)
    assert processor.job_logger.status == JobStatus.successful
    assert processor.job_logger.message == result


@pytest.mark.parametrize(
    "payload_updates,env_to_delete,filesystem_error,exists_result,open_error",
    [
        ({}, "S3_SECRETKEY", None, True, None),
        ({}, None, RuntimeError("S3 connection failed"), True, None),
        ({"input_safe_path": "file://product.SAFE"}, None, None, True, None),
        ({"output_zarr_dir_path": "file://zarr/out"}, None, None, True, None),
        ({}, None, None, {"safe-bucket/product.SAFE": False, "zarr-bucket": True}, None),
        ({}, None, None, {"safe-bucket/product.SAFE": True, "zarr-bucket": False}, None),
        ({}, None, None, True, Exception("AccessDenied")),
        ({}, None, None, True, Exception("Cannot create test object")),
    ],
)
def test_execute_reports_storage_errors_before_submitting_job(
    mocker,
    monkeypatch,
    payload_updates,
    env_to_delete,
    filesystem_error,
    exists_result,
    open_error,
):
    """Keep S3 preflight failures explicit without launching a Job."""
    _set_conversion_env(monkeypatch)
    if env_to_delete:
        monkeypatch.delenv(env_to_delete)
    processor = _build_processor(mocker)
    s3_fs = mocker.Mock()
    if isinstance(exists_result, dict):
        s3_fs.exists.side_effect = lambda path: exists_result.get(path, False)
    else:
        s3_fs.exists.return_value = exists_result
    s3_fs.open = mocker.Mock(side_effect=open_error) if open_error else mocker.mock_open()
    mocker.patch(
        "rs_dpr_service.processors.conversion_processor.fsspec.filesystem",
        return_value=s3_fs,
        side_effect=filesystem_error,
    )
    submit = mocker.patch.object(processor, "manage_processing_job")

    response = asyncio.run(processor.execute({**_valid_conversion_payload(), **payload_updates}))

    assert response == ("application/json", {"failed": processor.job_logger.job_id})
    assert processor.job_logger.status == JobStatus.failed
    submit.assert_not_called()


@pytest.mark.parametrize("zarr_format", [7, "2"])
def test_execute_rejects_invalid_zarr_format(mocker, zarr_format):
    """Reject invalid Zarr formats before accessing S3."""
    processor = _build_processor(mocker)
    check = mocker.patch.object(processor, "_check_s3_config")
    response = asyncio.run(processor.execute({**_valid_conversion_payload(), "zarr_format": zarr_format}))
    assert response == ("application/json", {"failed": processor.job_logger.job_id})
    assert processor.job_logger.message == "zarr_format must be 2 or 3"
    check.assert_not_called()


@pytest.mark.parametrize("failure_point", ["submit", "wait"])
async def test_conversion_reports_job_failures(mocker, failure_point):
    """Use Kubernetes lifecycle errors instead of Dask worker diagnostics."""
    processor = _build_processor(mocker)
    mocker.patch.object(
        processor.cluster_handler,
        "resolve_cluster",
        return_value=SimpleNamespace(name="cpm-cluster", options={"image": "cpm3:test"}),
    )
    launcher = mocker.patch("rs_dpr_service.processors.generic_processor.ProcessingJobLauncher").return_value
    launcher.wait = mocker.AsyncMock()
    getattr(launcher, failure_point).side_effect = ProcessingJobError("conversion pod ran out of memory")

    await processor.manage_processing_job(_valid_conversion_payload())

    assert processor.job_logger.status == JobStatus.failed
    assert "conversion pod ran out of memory" in processor.job_logger.message
