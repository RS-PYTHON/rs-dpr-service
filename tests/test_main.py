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

"""
Implement tests that are common to several services.

NOTE: COPY-PASTED FROM pytest_common_tests.py in RS-SERVER.
"""

import asyncio
import contextlib
import copy
import json
import logging
import threading
from dataclasses import asdict
from datetime import datetime
from importlib import reload
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from httpx import ASGITransport, AsyncClient
from starlette.exceptions import HTTPException as StarletteHTTPException

import rs_dpr_service.main as main_module
from rs_dpr_service.main import (
    ClusterInfo,
    DatabaseJobFormatError,
    JobsFormatError,
    build_cluster_info,
    format_job_data,
    format_jobs_data,
    init_db,
)
from rs_dpr_service.processing_job import DEFAULT_CONFIG_PATH, ProcessingJobSettings
from rs_dpr_service.processors.generic_processor import (
    processing_tasks,
    stop_processing_tasks,
)
from rs_dpr_service.utils.logging import EOPF_OUTPUT_LOG_ATTR

from .conftest import get_cluster_info


def test_lifespan_initializes_database_without_blocking(mocker, tmp_path):
    """Initialize the database outside the event loop after activating BlockBuster."""
    path = tmp_path / "database-config"
    path.write_text("config", encoding="utf-8")
    manager = mocker.Mock()
    app = mocker.Mock()
    init_blockbuster = mocker.patch.object(main_module, "init_blockbuster")

    def init_database():
        assert path.read_text(encoding="utf-8") == "config"
        return manager

    mocker.patch.object(main_module, "init_db", side_effect=init_database)

    async def run():
        async with main_module.app_lifespan(app):
            assert app.state.process_manager is manager
            init_blockbuster.assert_called_once_with()

    asyncio.run(run())


async def test_lifespan_cancels_local_monitors_without_failing_the_processing(mocker):
    """Stop the in-process monitor on shutdown, leaving the Kubernetes execution independent."""
    manager = mocker.Mock()
    mocker.patch.object(main_module, "init_db", return_value=manager)
    started = asyncio.Event()
    stopped = asyncio.Event()

    async def monitor(_data):
        started.set()
        try:
            await asyncio.Event().wait()
        finally:
            stopped.set()

    async with main_module.app_lifespan(main_module.app):
        processor = main_module.GenericProcessor(manager, get_cluster_info())
        mocker.patch.object(processor, "manage_processing_job", side_effect=monitor)
        await processor.execute({})
        await asyncio.wait_for(started.wait(), timeout=2)
        task = next(iter(processing_tasks))
    assert task.cancelled()
    assert stopped.is_set()
    assert not processing_tasks
    assert all(call.args[1]["status"] != "failed" for call in manager.update_job.call_args_list)


def job_record(identifier: str, status: str = "running") -> dict:
    """Create a database-shaped job payload for endpoint tests."""
    return {
        "identifier": identifier,
        "status": status,
        "type": "process",
        "progress": 55 if status == "running" else 100,
        "message": "Test detail",
        "created": datetime(2026, 4, 20, 10, 0, 0),
        "updated": datetime(2026, 4, 20, 11, 0, 0),
        "processID": "mockup",
    }


@pytest.mark.parametrize("blocked_pool", [None, "kubernetes", "dask"])
async def test_api_remains_responsive_with_fifty_active_monitors(mocker, monkeypatch, blocked_pool):
    """Launch and query jobs while 50 monitors run, even when a dedicated pool is saturated."""
    loop = asyncio.get_running_loop()
    all_monitored = asyncio.Event()
    pool_saturated = asyncio.Event()
    release = threading.Event()
    finished = threading.Event()
    lock = threading.Lock()
    observed: set[str] = set()
    blocked_calls = 0
    slow_kubernetes = False

    def block_call():
        nonlocal blocked_calls
        with lock:
            blocked_calls += 1
            if blocked_calls == 8:
                loop.call_soon_threadsafe(pool_saturated.set)
        if not release.wait(10):
            raise TimeoutError("Test did not release the blocked I/O")
        return {}

    def read_status(name, _namespace, **kwargs):
        assert kwargs["_request_timeout"] == (5, 30)
        if slow_kubernetes:
            block_call()
        with lock:
            observed.add(name)
            if len(observed) >= 50:
                loop.call_soon_threadsafe(all_monitored.set)
        return SimpleNamespace(status=SimpleNamespace(succeeded=1 if finished.is_set() else None, conditions=[]))

    manager = mocker.Mock()
    manager.get_job.side_effect = job_record
    manager.get_jobs.return_value = {"jobs": [job_record("existing-job")]}
    monkeypatch.setattr(main_module.app.state, "process_manager", manager, raising=False)
    monkeypatch.setitem(main_module.processor_types, "mockup", main_module.GenericProcessor)
    mocker.patch(
        "rs_dpr_service.processors.generic_processor.DaskClusterHandler.resolve_cluster",
        return_value=SimpleNamespace(options={"image": "processor:test"}),
    )
    batch = mocker.Mock()
    batch.read_namespaced_job_status.side_effect = read_status
    batch.create_namespaced_job.return_value = SimpleNamespace(metadata=SimpleNamespace(uid="uid"))
    core = mocker.Mock()
    core.list_namespaced_pod.return_value = SimpleNamespace(items=[])
    launcher = main_module.ProcessingJobLauncher(
        ProcessingJobSettings("processing", DEFAULT_CONFIG_PATH, "test-secret", poll_seconds=0.01),
        batch_api=batch,
        core_api=core,
    )
    mocker.patch("rs_dpr_service.processors.generic_processor.ProcessingJobLauncher", return_value=launcher)
    body = {
        **asdict(get_cluster_info()),
        "s3_config_dir": "s3://test/config",
        "payload_subpath": "payload.yaml",
        "s3_report_dir": "s3://test/reports",
    }
    tasktable_tasks = []
    try:
        async with AsyncClient(transport=ASGITransport(app=main_module.app), base_url="http://testserver") as http:
            launches = await asyncio.wait_for(
                asyncio.gather(*(http.post("/dpr/processes/mockup/execution", json=body) for _ in range(50))),
                timeout=5,
            )
            assert all(response.status_code == 201 for response in launches)
            identifiers = [response.json()["jobID"] for response in launches]
            assert len(set(identifiers)) == 50
            await asyncio.wait_for(all_monitored.wait(), timeout=5)
            assert len(processing_tasks) == 50

            if blocked_pool == "kubernetes":
                slow_kubernetes = True
            elif blocked_pool == "dask":
                processor = main_module.GenericProcessor(manager, get_cluster_info())
                mocker.patch.object(processor, "_get_tasktable", side_effect=block_call)
                tasktable_tasks = [asyncio.create_task(processor.get_tasktable()) for _ in range(8)]
            if blocked_pool:
                await asyncio.wait_for(pool_saturated.wait(), timeout=5)

            responses = await asyncio.wait_for(
                asyncio.gather(
                    *(http.get(f"/dpr/jobs/{identifier}") for identifier in identifiers),
                    http.get("/dpr/jobs"),
                    http.post("/dpr/processes/mockup/execution", json=body),
                ),
                timeout=2,
            )
            assert all(response.status_code == 200 for response in responses[:-1])
            assert responses[-1].status_code == 201
            assert [response.json()["jobID"] for response in responses[:50]] == identifiers
            assert responses[-2].json()["jobs"][0]["jobID"] == "existing-job"
            assert not finished.is_set()

            finished.set()
            release.set()
            await asyncio.wait_for(asyncio.gather(*tuple(processing_tasks), *tasktable_tasks), timeout=5)
            assert not processing_tasks
            statuses = [call.args[1]["status"] for call in manager.update_job.call_args_list]
            assert statuses.count("successful") == 51
            assert "failed" not in statuses
    finally:
        finished.set()
        release.set()
        await asyncio.gather(*tasktable_tasks, return_exceptions=True)
        await stop_processing_tasks()


def test_build_cluster_info_all_fields():
    """Test the default behaviour for all parameters set."""
    data = {
        "jupyter_token": "jupyter",
        "dask_gateway_address": "http://dask-gateway.test",
        "cluster_label": "dask-l0",
        "cluster_instance": "instance-1",
    }  # nosec

    result = build_cluster_info(data)

    assert isinstance(result, ClusterInfo)
    assert result.jupyter_token == "jupyter"  # nosec
    assert result.dask_gateway_address == "http://dask-gateway.test"
    assert result.cluster_label == "dask-l0"  # nosec
    assert result.cluster_instance == "instance-1"  # nosec


def test_build_cluster_info_without_cluster_instance():
    """Test if the optional parameter is set to default value."""
    data = {
        "jupyter_token": "jupyter",  # nosec
        "dask_gateway_address": "http://dask-gateway.test",
        "cluster_label": "dask-l0",  # nosec
    }

    result = build_cluster_info(data)

    assert result.jupyter_token == "jupyter"  # nosec
    assert result.dask_gateway_address == "http://dask-gateway.test"
    assert result.cluster_label == "dask-l0"  # nosec
    assert result.cluster_instance == ""


def test_build_cluster_info_missing_jupyter_token():
    """Test if an error is raised when required parameters are not supplied."""
    data = {
        "cluster_label": "dask-l0",
    }

    with pytest.raises(StarletteHTTPException) as exc:
        build_cluster_info(data)

    assert exc.value.status_code == 400
    assert "Missing required field" in exc.value.detail


def test_format_jobs_data_missing_jobs_key():
    """Test that format_jobs_data raises when the 'jobs' key is missing."""
    with pytest.raises(JobsFormatError) as exc:
        format_jobs_data({"attr1": "val1", "attr2": "val2"})

    assert "missing 'jobs' key" in str(exc.value)


def test_format_jobs_data_wrong_input_type():
    """Test that format_jobs_data raises when input is not a dictionary."""
    with pytest.raises(JobsFormatError) as exc:
        format_jobs_data("wrong_data")  # type: ignore

    assert "Expected a dictionary as input" in str(exc.value)


def test_format_jobs_data_valid_input():
    """Test that format_jobs_data adds links and formats each job entry."""
    created = datetime(2026, 4, 19, 10, 30, 0)
    updated = datetime(2026, 4, 19, 11, 45, 0)
    jobs = {
        "jobs": [
            {
                "identifier": "job-1",
                "status": "running",
                "created": created,
                "updated": updated,
                "finished": None,
                "_sa_instance_state": "state",
                "location": "result-path",
                "mimetype": "application/json",
            },
        ],
    }

    result = format_jobs_data(jobs)

    assert "links" in result
    assert result["links"][0]["title"] == "List of jobs"
    assert result["jobs"] == [
        {
            "jobID": "job-1",
            "status": "running",
            "created": "2026-04-19T10:30:00Z",
            "updated": "2026-04-19T11:45:00Z",
        },
    ]


def test_format_job_data_missing_identifier():
    """Test that format_job_data raises when identifier is missing."""
    with pytest.raises(DatabaseJobFormatError) as exc:
        format_job_data({"status": "running"})

    assert "attribute 'identifier' is missing" in str(exc.value)


def test_format_job_data_valid_input():
    """Test that format_job_data reformats a valid database job."""
    created = datetime(2026, 4, 19, 10, 30, 0)
    started = datetime(2026, 4, 19, 10, 31, 0)
    job = {
        "identifier": "job-1",
        "status": "successful",
        "created": created,
        "started": started,
        "finished": None,
        "_sa_instance_state": "state",
        "location": "result-path",
        "mimetype": "application/json",
        "message": "done",
    }

    result = format_job_data(job)

    assert result == {
        "jobID": "job-1",
        "status": "successful",
        "created": "2026-04-19T10:30:00Z",
        "started": "2026-04-19T10:31:00Z",
        "message": "done",
    }


def test_init_db_invalid_manager_definition(mocker):
    """Test that init_db raises when pygeoapi manager config is invalid."""
    mocker.patch.object(main_module, "api", mocker.Mock(config={"manager": None}))

    with pytest.raises(RuntimeError, match="Error reading the manager definition"):
        init_db()


def test_init_db_retries_then_succeeds(mocker):
    """Test that init_db retries after a database error and then returns a manager."""
    manager_def = {"connection": {"host": "db-host"}}
    engine = mocker.Mock()
    engine.url = "postgresql://db-host"
    postgres_manager = mocker.Mock(name="postgres_manager")
    create_all = mocker.patch.object(
        main_module.Base.metadata,
        "create_all",
        side_effect=[main_module.SQLAlchemyError("db down"), None],
    )
    sleep_mock = mocker.patch("rs_dpr_service.main.sleep")
    get_engine_mock = mocker.patch("rs_dpr_service.main.get_engine", return_value=engine)
    postgres_manager_mock = mocker.patch("rs_dpr_service.main.PostgreSQLManager", return_value=postgres_manager)
    mocker.patch.object(main_module, "api", mocker.Mock(config={"manager": manager_def}))

    result = init_db(pause=5, timeout=10)

    assert result is postgres_manager
    get_engine_mock.assert_called_once_with(driver_name="postgresql+psycopg2", **manager_def["connection"])
    assert create_all.call_count == 2
    sleep_mock.assert_called_once_with(5)
    postgres_manager_mock.assert_called_once_with(manager_def)


def test_init_db_raises_on_timeout(mocker):
    """Test that init_db re-raises the database error when timeout is reached."""
    manager_def = {"connection": {"host": "db-host"}}
    engine = mocker.Mock()
    engine.url = "postgresql://db-host"
    mocker.patch.object(
        main_module.Base.metadata,
        "create_all",
        side_effect=main_module.SQLAlchemyError("db down"),
    )
    sleep_mock = mocker.patch("rs_dpr_service.main.sleep")
    mocker.patch("rs_dpr_service.main.get_engine", return_value=engine)
    mocker.patch.object(main_module, "api", mocker.Mock(config={"manager": manager_def}))

    with pytest.raises(main_module.SQLAlchemyError, match="db down"):
        init_db(pause=5, timeout=0)

    sleep_mock.assert_not_called()


def test_get_processes_endpoint(client):
    """Test the endpoint that lists all available DPR processes."""
    response = client.get("/dpr/processes")

    assert response.status_code == 200
    payload = response.json()
    assert "processes" in payload
    assert "links" in payload
    assert payload["links"][0]["rel"] == "self"
    assert payload["links"][0]["title"] == "List of processes"
    assert {process["id"] for process in payload["processes"]} == set(main_module.processor_types)


def test_get_resource_endpoint_returns_404_for_unknown_resource(client):
    """Test the endpoint response when the requested process does not exist."""
    response = client.get("/dpr/processes/unknown-process")

    assert response.status_code == 404
    assert response.json()["detail"] == "Process 'unknown-process' not found"


def test_get_resource_endpoint_returns_tasktable_for_mockup_process(client, mocker):
    """Test the endpoint response for a known process resource."""
    client.app.state.process_manager = mocker.Mock()

    response = client.get("/dpr/processes/mockup", params=asdict(get_cluster_info()))

    assert response.status_code == 200
    payload = response.json()
    assert payload["tasktable"]["name"] == "mockup-processor"
    assert payload["tasktable"]["version"] == "1.0"


def test_execute_process_returns_404_for_unknown_resource(client, mocker):
    """Test the execution endpoint when the requested process does not exist."""
    span = mocker.Mock()
    start_span_mock = mocker.patch("rs_dpr_service.main.start_span")
    start_span_mock.return_value.__enter__.return_value = span
    start_span_mock.return_value.__exit__.return_value = False
    mocker.patch(
        "rs_dpr_service.main.validate_request",
        return_value={"jupyter_token": "jupyter", "cluster_label": "dask-l0"},  # nosec
    )

    response = client.post("/dpr/processes/unknown-process/execution", json={})

    assert response.status_code == 404
    assert response.json()["detail"] == "Process 'unknown-process' not found"
    span.set_status.assert_called_once()


def test_execute_process_endpoint_success(client, mocker):
    """Test the execution endpoint for a valid process with a successful execution."""
    span = mocker.Mock()
    start_span_mock = mocker.patch("rs_dpr_service.main.start_span")
    start_span_mock.return_value.__enter__.return_value = span
    start_span_mock.return_value.__exit__.return_value = False
    valid_body = asdict(get_cluster_info())

    # Let client.post() call the real validate_request(), but provide a stable request body.
    mocker.patch(
        "starlette.requests.Request.body",
        new=AsyncMock(return_value=json.dumps(valid_body).encode()),
    )
    # Mock the OpenAPI adapter/validator so only the external validation layer is bypassed.
    openapi_request_mock = mocker.patch("rs_dpr_service.openapi_validation.StarletteOpenAPIRequest")
    validate_openapi_mock = mocker.patch("rs_dpr_service.openapi_validation.OPENAPI.validate_request")
    mocker.patch("rs_dpr_service.main.validate_response")
    process_manager = mocker.Mock()
    process_manager.get_job.return_value = job_record("job-1", status="accepted")
    client.app.state.process_manager = process_manager

    class SuccessfulProcessor:
        """Fake processor used to test the success path."""

        def __init__(self, db_process_manager, cluster_info):
            self.db_process_manager = db_process_manager
            self.cluster_info = cluster_info

        async def execute(self, data):
            """Return a successful DPR execution payload."""
            assert self.db_process_manager is process_manager
            assert self.cluster_info.cluster_label == "dask-l0"
            assert data == valid_body
            return "application/json", {"accepted": "job-1"}

    api_mock = mocker.Mock()
    api_mock.config = {"resources": {"mockup": {"processor": {"name": "mockup"}}}}
    mocker.patch.object(main_module, "api", api_mock)
    mocker.patch.dict(main_module.processor_types, {"mockup": SuccessfulProcessor}, clear=False)

    response = client.post("/dpr/processes/mockup/execution", json={})

    assert response.status_code == 201
    assert response.json() == format_job_data(process_manager.get_job.return_value)
    openapi_request_mock.assert_called_once()
    validate_openapi_mock.assert_called_once_with(openapi_request_mock.return_value)
    process_manager.get_job.assert_called_once_with("job-1")
    span.set_status.assert_called_once()


def test_execute_process_returns_404_for_unknown_processor_name(client, mocker):
    """Test the execution endpoint when a configured processor is missing from processor_types."""
    span = mocker.Mock()
    start_span_mock = mocker.patch("rs_dpr_service.main.start_span")
    start_span_mock.return_value.__enter__.return_value = span
    start_span_mock.return_value.__exit__.return_value = False
    mocker.patch(
        "rs_dpr_service.main.validate_request",
        return_value=asdict(get_cluster_info()),
    )
    api_mock = mocker.Mock()
    api_mock.config = {"resources": {"mockup": {"processor": {"name": "unknown_processor"}}}}
    mocker.patch.object(main_module, "api", api_mock)

    response = client.post("/dpr/processes/mockup/execution", json={})

    assert response.status_code == 404
    assert response.json()["detail"] == "Processor 'unknown_processor' not found"
    span.set_status.assert_called_once()


def test_execute_process_records_error_when_processor_execution_fails(client, mocker):
    """Test the execution endpoint when the processor raises an exception."""
    span = mocker.Mock()
    start_span_mock = mocker.patch("rs_dpr_service.main.start_span")
    start_span_mock.return_value.__enter__.return_value = span
    start_span_mock.return_value.__exit__.return_value = False
    mocker.patch("rs_dpr_service.main.validate_request", return_value=asdict(get_cluster_info()))
    record_error = mocker.patch("rs_dpr_service.main.record_error")
    client.app.state.process_manager = mocker.Mock()

    class FailingProcessor:
        """Fake processor used to test the error path."""

        def __init__(self, db_process_manager, cluster_info):
            self.db_process_manager = db_process_manager
            self.cluster_info = cluster_info

        async def execute(self, data):
            """Raise an exception to exercise the error path."""
            raise ValueError("processor exploded")

    api_mock = mocker.Mock()
    api_mock.config = {"resources": {"mockup": {"processor": {"name": "mockup"}}}}
    mocker.patch.object(main_module, "api", api_mock)
    mocker.patch.dict(main_module.processor_types, {"mockup": FailingProcessor}, clear=False)

    response = client.post("/dpr/processes/mockup/execution", json={})

    assert response.status_code == 500
    assert response.json()["detail"] == "processor exploded"
    record_error.assert_called_once()


def test_get_job_status_endpoint_success(client, mocker):
    """Test the job status endpoint when the job exists."""
    process_manager = mocker.Mock()
    client.app.state.process_manager = process_manager
    process_manager.get_job.return_value = job_record("job-1")

    response = client.get("/dpr/jobs/job-1")

    assert response.status_code == 200
    assert response.json() == format_job_data(process_manager.get_job.return_value)


def test_get_job_status_endpoint_returns_404_for_unknown_job(client, mocker):
    """Test the job status endpoint when the job does not exist."""
    process_manager = mocker.Mock()
    client.app.state.process_manager = process_manager
    process_manager.get_job.side_effect = main_module.JobNotFoundError

    response = client.get("/dpr/jobs/unknown-job")

    assert response.status_code == 404
    assert response.json()["detail"] == "Job with ID unknown-job not found"


@pytest.mark.asyncio
async def test_get_job_logs_endpoint_returns_404_for_unknown_job(mocker):
    """Test the job logs endpoint when the job does not exist."""
    process_manager = mocker.Mock()
    main_module.app.state.process_manager = process_manager
    process_manager.get_job.side_effect = main_module.JobNotFoundError

    response = await main_module.get_job_logs_endpoint(mocker.Mock(), "unknown-job")

    assert response.status_code == 404
    assert json.loads(response.body) == "Job with ID unknown-job not found"


def logs_request(mocker, disconnected, last_event_id=None):
    """Return a mocked request for the job logs endpoint."""
    request = mocker.Mock()
    request.headers = {"last-event-id": last_event_id} if last_event_id is not None else {}
    if isinstance(disconnected, list):
        request.is_disconnected = AsyncMock(side_effect=disconnected)
    else:
        request.is_disconnected = AsyncMock(return_value=disconnected)
    return request


def emit_job_log(message: str):
    """Emit a raw EOPF output job log the same way dask_client.forward_logging does."""
    logging.getLogger("rs_dpr_service.dask.call_dask").info(message, extra={EOPF_OUTPUT_LOG_ATTR: True})


@pytest.mark.asyncio
async def test_get_job_logs_endpoint_streams_buffered_and_new_logs(mocker):
    """Test that logs emitted before and after the connection are streamed as SSE events with IDs."""
    process_manager = mocker.Mock()
    main_module.app.state.process_manager = process_manager
    process_manager.get_job.return_value = job_record("job-1")
    main_module.job_log_handler.clear("job-1")
    emit_job_log("[JOB:job-1] Processing started")

    response = await main_module.get_job_logs_endpoint(logs_request(mocker, [False, False, True]), "job-1")
    body_iterator = response.body_iterator

    try:
        assert response.status_code == 200
        assert response.media_type == "text/event-stream"
        assert response.headers["x-accel-buffering"] == "no"
        assert await anext(body_iterator) == f"retry: {main_module.LOGS_SSE_RETRY_MS}\n: connected\n\n"
        assert await anext(body_iterator) == "id: 0\ndata: Processing started\n\n"

        # Emit a multiline log from another thread, like the dask client IO thread does
        await asyncio.to_thread(emit_job_log, "[JOB:job-1] line 1\nline 2")
        assert await anext(body_iterator) == "id: 1\ndata: line 1\ndata: line 2\n\n"
        with pytest.raises(StopAsyncIteration):
            await anext(body_iterator)
        assert main_module.job_log_handler._jobs["job-1"].waiters == set()  # pylint: disable=protected-access
    finally:
        with contextlib.suppress(Exception):
            await body_iterator.aclose()
        main_module.job_log_handler.clear("job-1")


@pytest.mark.asyncio
async def test_job_lifecycle_and_package_list_are_streamed_as_separate_events(mocker, monkeypatch):
    """Keep Kubernetes lifecycle messages and a multiline package list visible in the SSE stream."""
    process_manager = mocker.Mock()
    monkeypatch.setattr(main_module.app.state, "process_manager", process_manager, raising=False)
    process_manager.get_job.return_value = job_record("job-package")
    main_module.job_log_handler.clear("job-package")
    mocker.patch("rs_dpr_service.processing_job.watch.Watch").return_value.stream.return_value = iter(
        [
            "2026-12-10 10:00:00,000 - __main__ - DEBUG - [JOB:job-package] Python package versions:",
            "[",
            '  "a==1",',
            '  "b==2"',
            "]",
        ],
    )
    launcher = main_module.ProcessingJobLauncher(
        mocker.Mock(namespace="processing"),
        batch_api=mocker.Mock(),
        core_api=mocker.Mock(),
    )
    logging.getLogger("rs_dpr_service.processing_job").info("[JOB:job-package] Kubernetes pod 'pod-1' is Running")
    launcher._relay_logs("pod-1", "job-package")  # pylint: disable=protected-access

    response = await main_module.get_job_logs_endpoint(logs_request(mocker, [False, True]), "job-package")
    body_iterator = response.body_iterator
    try:
        await anext(body_iterator)
        lifecycle = await anext(body_iterator)
        packages = await anext(body_iterator)
        assert "Kubernetes pod 'pod-1' is Running" in lifecycle
        assert 'Python package versions:\ndata: [\ndata:   "a==1",\ndata:   "b==2"\ndata: ]\n\n' in packages
        with pytest.raises(StopAsyncIteration):
            await anext(body_iterator)
    finally:
        await body_iterator.aclose()
        main_module.job_log_handler.clear("job-package")


@pytest.mark.asyncio
async def test_get_job_logs_endpoint_resumes_from_last_event_id(mocker):
    """Test that a reconnecting client only receives the logs after its Last-Event-ID."""
    process_manager = mocker.Mock()
    main_module.app.state.process_manager = process_manager
    process_manager.get_job.return_value = job_record("job-1")
    main_module.job_log_handler.clear("job-1")
    for i in range(3):
        emit_job_log(f"[JOB:job-1] log {i}")

    response = await main_module.get_job_logs_endpoint(logs_request(mocker, [False, True], "0"), "job-1")
    body_iterator = response.body_iterator

    try:
        await anext(body_iterator)  # connected message
        assert await anext(body_iterator) == "id: 1\ndata: log 1\n\n"
        assert await anext(body_iterator) == "id: 2\ndata: log 2\n\n"
        with pytest.raises(StopAsyncIteration):
            await anext(body_iterator)
    finally:
        with contextlib.suppress(Exception):
            await body_iterator.aclose()
        main_module.job_log_handler.clear("job-1")


@pytest.mark.asyncio
async def test_get_job_logs_endpoint_sends_keepalive_until_job_finishes(mocker):
    """Test that the log stream emits keepalive messages and stops for terminal jobs."""
    process_manager = mocker.Mock()
    main_module.app.state.process_manager = process_manager
    process_manager.get_job.side_effect = [
        job_record("job-1", status="running"),  # job existence check
        job_record("job-1", status="running"),
        job_record("job-1", status="successful"),
    ]
    mocker.patch.object(main_module, "LOGS_SSE_KEEPALIVE_SECONDS", 0.01)
    main_module.job_log_handler.clear("job-1")

    response = await main_module.get_job_logs_endpoint(logs_request(mocker, False), "job-1")
    body_iterator = response.body_iterator

    try:
        await anext(body_iterator)  # connected message
        assert await anext(body_iterator) == ": keepalive\n\n"
        assert await anext(body_iterator) == ": keepalive\n\n"
        with pytest.raises(StopAsyncIteration):
            await anext(body_iterator)
    finally:
        with contextlib.suppress(Exception):
            await body_iterator.aclose()
        main_module.job_log_handler.clear("job-1")


def test_get_jobs_endpoint_success(client, mocker):
    """Test the jobs endpoint when jobs are available."""
    process_manager = mocker.Mock()
    client.app.state.process_manager = process_manager
    process_manager.get_jobs.return_value = {"jobs": [job_record("job-1")], "numberMatched": 1}

    response = client.get("/dpr/jobs")

    assert response.status_code == 200
    assert response.json() == format_jobs_data(process_manager.get_jobs.return_value)


def test_get_jobs_endpoint_returns_404_on_error(client, mocker):
    """Test the jobs endpoint when get_jobs raises an exception."""
    process_manager = mocker.Mock()
    client.app.state.process_manager = process_manager
    process_manager.get_jobs.side_effect = Exception("get_jobs failed")

    response = client.get("/dpr/jobs")

    assert response.status_code == 404
    assert response.json()["detail"] == "get_jobs failed"


def test_delete_job_endpoint_success(client, mocker):
    """Test the delete job endpoint when the job exists."""
    launcher = mocker.patch("rs_dpr_service.main.ProcessingJobLauncher")
    process_manager = mocker.Mock()
    client.app.state.process_manager = process_manager
    process_manager.get_job.return_value = copy.deepcopy(job_record("job-1"))

    response = client.delete("/dpr/jobs/job-1")

    expected_job = format_job_data(
        {
            **job_record("job-1"),
            "message": "Job job-1 deleted successfully",
        },
    )
    assert response.status_code == 200
    assert response.json() == expected_job
    launcher.return_value.delete.assert_called_once_with("job-1")
    process_manager.delete_job.assert_called_once_with("job-1")


def test_delete_job_endpoint_returns_404_for_unknown_job(client, mocker):
    """Test the delete job endpoint when the job does not exist."""
    launcher = mocker.patch("rs_dpr_service.main.ProcessingJobLauncher")
    process_manager = mocker.Mock()
    client.app.state.process_manager = process_manager
    process_manager.get_job.side_effect = main_module.JobNotFoundError

    response = client.delete("/dpr/jobs/unknown-job")

    assert response.status_code == 404
    assert response.json()["detail"] == "Job with ID unknown-job not found"
    launcher.return_value.delete.assert_called_once_with("unknown-job")


def test_variable_processors(client, mocker, monkeypatch):
    """Test that only ceertain processors are exposed."""
    client.app.state.process_manager = mocker.Mock()

    monkeypatch.setenv(
        "DPR_ENABLED_PROCESSORS",
        "conv_safe_zarr,s1_l0,s3_l0",
    )

    reload(main_module)
    response = client.get("/dpr/processes")
    assert response.status_code == 200

    processes = {p["id"] for p in response.json()["processes"]}

    assert processes == {
        "conv_safe_zarr",
        "s1_l0",
        "s3_l0",
    }

    assert "mockup" not in processes
