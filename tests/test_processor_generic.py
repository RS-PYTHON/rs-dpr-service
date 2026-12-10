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

"""Tests for rs_dpr_service.processors.generic_processor."""

import asyncio
import sys
import types

import pytest
from dask_gateway.client import GatewayServerError
from pygeoapi.util import JobStatus

from rs_dpr_service.processors.generic_processor import GenericProcessor

from .conftest import get_cluster_info


@pytest.mark.parametrize("local_mode", [False, True])
def test_execute_schedules_the_kubernetes_job_without_a_dask_client(mocker, monkeypatch, local_mode):
    """Schedule EOPF in a Job even with the retired fallback switch."""
    monkeypatch.setenv("DPR_PROCESSING_IN_KUBERNETES_JOB", "false")
    monkeypatch.setattr("rs_dpr_service.processors.generic_processor.LOCAL_MODE", local_mode)
    processor = GenericProcessor(db_process_manager=mocker.Mock(), cluster_info=get_cluster_info())
    data = {"input": "${UNCHANGED}", "experimental_config": {"local_cluster": {"enabled": True}}}
    manage = mocker.patch.object(processor, "manage_processing_job")
    setup = mocker.patch.object(processor.cluster_handler, "setup_dask_connection")
    create_task = mocker.spy(asyncio, "create_task")

    async def run():
        """Wait for the scheduled execution to finish."""
        result = await processor.execute(data)
        assert result == ("application/json", {"running": processor.job_logger.job_id})
        await create_task.spy_return

    asyncio.run(run())

    manage.assert_called_once_with(data)
    setup.assert_not_called()


def test_start_processor_reports_job_monitoring_failures(mocker):
    """Mark the job failed if the monitoring thread raises."""
    db_process_manager = mocker.Mock()
    processor = GenericProcessor(db_process_manager=db_process_manager, cluster_info=get_cluster_info())
    mocker.patch.object(processor, "manage_processing_job", side_effect=GatewayServerError("gateway down"))

    result = asyncio.run(processor.start_processor({"input": "value"}))

    assert result == ("application/json", {"failed": processor.job_logger.job_id})
    update = db_process_manager.update_job.call_args_list[-1].args[1]
    assert update["status"] == JobStatus.failed.value
    assert "gateway down" in update["message"]


def test_get_tasktable_returns_dask_result_and_closes_client(mocker):
    """Test get_tasktable() on the nominal path and close the Dask client."""
    fake_s3fs = types.ModuleType("s3fs")
    setattr(fake_s3fs, "S3FileSystem", type("S3FileSystem", (), {}))
    mocker.patch.dict(sys.modules, {"s3fs": fake_s3fs})

    db_process_manager = mocker.Mock()
    processor = GenericProcessor(
        db_process_manager=db_process_manager,
        cluster_info=get_cluster_info(),
        tasktable_module="fake.module",
        tasktable_class="FakeTaskTable",
    )

    current_span = mocker.Mock()
    current_span.get_span_context.return_value = mocker.Mock()
    future = mocker.Mock()
    future.result.return_value = {"tasktable": "value"}
    dask_client = mocker.Mock()
    dask_client.submit.return_value = future

    # Branch under test: setup succeeds, submit succeeds, result() is returned unchanged.
    mocker.patch("rs_dpr_service.processors.generic_processor.trace.get_current_span", return_value=current_span)
    setup_dask_connection = mocker.patch.object(
        processor.cluster_handler,
        "setup_dask_connection",
        return_value=dask_client,
    )

    result = asyncio.run(processor.get_tasktable())

    # The client only handles the forwarded log records of its job
    setup_dask_connection.assert_called_once_with(processor.job_logger.job_id)
    dask_client.submit.assert_called_once()
    dask_client.close.assert_called_once_with()
    assert result == {"tasktable": "value"}


def test_get_tasktable_does_not_block_event_loop(mocker, tmp_path):
    """Run the Dask connection and result retrieval outside the event loop."""
    processor = GenericProcessor(db_process_manager=mocker.Mock(), cluster_info=get_cluster_info())
    path = tmp_path / "tasktable"
    path.write_text("tasktable", encoding="utf-8")
    client = mocker.Mock()
    client.submit.return_value.result.side_effect = lambda: path.read_text(encoding="utf-8")

    def connect(_job_id):
        path.read_text(encoding="utf-8")
        return client

    mocker.patch.object(processor.cluster_handler, "setup_dask_connection", side_effect=connect)
    assert asyncio.run(processor.get_tasktable()) == "tasktable"
    client.close.assert_called_once_with()


def test_get_tasktable_returns_empty_dask_result(mocker):
    """Test get_tasktable() returns an empty Dask tasktable result unchanged."""
    fake_s3fs = types.ModuleType("s3fs")
    setattr(fake_s3fs, "S3FileSystem", type("S3FileSystem", (), {}))
    mocker.patch.dict(sys.modules, {"s3fs": fake_s3fs})

    db_process_manager = mocker.Mock()
    processor = GenericProcessor(
        db_process_manager=db_process_manager,
        cluster_info=get_cluster_info(),
        tasktable_module="fake.module",
        tasktable_class="FakeTaskTable",
    )

    current_span = mocker.Mock()
    current_span.get_span_context.return_value = mocker.Mock()
    future = mocker.Mock()
    future.result.return_value = {}
    dask_client = mocker.Mock()
    dask_client.submit.return_value = future

    # Branch under test: an empty Dask result is returned unchanged.
    mocker.patch("rs_dpr_service.processors.generic_processor.trace.get_current_span", return_value=current_span)
    setup_dask_connection = mocker.patch.object(
        processor.cluster_handler,
        "setup_dask_connection",
        return_value=dask_client,
    )

    result = asyncio.run(processor.get_tasktable())

    # The client only handles the forwarded log records of its job
    setup_dask_connection.assert_called_once_with(processor.job_logger.job_id)
    dask_client.submit.assert_called_once()
    dask_client.close.assert_called_once_with()
    assert result == {}


def test_get_tasktable_reraises_when_dask_tasktable_retrieval_fails(mocker):
    """Test get_tasktable() when the Dask tasktable retrieval raises an exception."""
    fake_s3fs = types.ModuleType("s3fs")
    setattr(fake_s3fs, "S3FileSystem", type("S3FileSystem", (), {}))
    mocker.patch.dict(sys.modules, {"s3fs": fake_s3fs})

    db_process_manager = mocker.Mock()
    processor = GenericProcessor(
        db_process_manager=db_process_manager,
        cluster_info=get_cluster_info(),
        tasktable_module="fake.module",
        tasktable_class="FakeTaskTable",
    )

    current_span = mocker.Mock()
    current_span.get_span_context.return_value = mocker.Mock()
    future = mocker.Mock()
    future.result.side_effect = RuntimeError("tasktable boom")
    dask_client = mocker.Mock()
    dask_client.submit.return_value = future

    # Branch under test: result() raises, logger.exception() runs, and finally closes the client.
    logger_exception = mocker.patch("rs_dpr_service.processors.generic_processor.logger.exception")
    mocker.patch("rs_dpr_service.processors.generic_processor.trace.get_current_span", return_value=current_span)
    setup_dask_connection = mocker.patch.object(
        processor.cluster_handler,
        "setup_dask_connection",
        return_value=dask_client,
    )

    explain = mocker.patch(
        "rs_dpr_service.processors.generic_processor.explain_task_failure",
        return_value="Diagnostic of the dask workers...",
    )

    with pytest.raises(RuntimeError, match="tasktable boom"):
        asyncio.run(processor.get_tasktable())

    # The client only handles the forwarded log records of its job
    setup_dask_connection.assert_called_once_with(processor.job_logger.job_id)
    dask_client.submit.assert_called_once()
    logger_exception.assert_called_once()
    # The diagnostic of the dead dask workers, if any, is logged with the error
    explain.assert_called_once_with(dask_client, future.result.side_effect)
    assert logger_exception.call_args.args[0].endswith("\nDiagnostic of the dask workers...")
    dask_client.close.assert_called_once_with()
