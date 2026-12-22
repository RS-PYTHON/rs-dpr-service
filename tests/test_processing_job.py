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

"""Tests for rs_dpr_service.processing_job."""

import asyncio
import json
import logging
from contextlib import contextmanager
from datetime import datetime
from types import SimpleNamespace as NS

import pytest
from kubernetes.client.exceptions import ApiException
from pygeoapi.util import JobStatus
from urllib3.exceptions import ProtocolError

from rs_dpr_service.processing_job import (
    DEFAULT_CONFIG_PATH,
    KUBERNETES_REQUEST_TIMEOUT,
    ProcessingJobError,
    ProcessingJobLauncher,
    ProcessingJobSettings,
    build_job_manifest,
    build_runner_env,
    load_job_config,
)
from rs_dpr_service.processors.generic_processor import GenericProcessor
from rs_dpr_service.utils.logging import JobLogHandler

from .conftest import get_cluster_info

JOB_ID = "3f2c9e5a-1b7d-11f1-8012-bf6acbdc1c55"
JOB_NAME = f"dpr-{JOB_ID}"
DATA = {
    "s3_config_dir": "s3://bucket/config/",
    "payload_subpath": "payload.yaml",
    "s3_report_dir": "s3://bucket/reports/",
}


def runner_container(manifest: dict) -> dict:
    """Return the runner container of a Job manifest."""
    return manifest["spec"]["template"]["spec"]["containers"][0]


@pytest.mark.parametrize("processor_name", ["s3l0", "mockup", "unknown-processor"])
def test_build_job_manifest_sets_the_processing_fields_and_keeps_the_template(processor_name):
    """The processing fields are set in the parsed template, the other template fields are kept."""
    job_config = load_job_config(DEFAULT_CONFIG_PATH)
    job_config["template"]["spec"]["template"]["spec"]["tolerations"] = [{"key": "role", "value": "driver"}]
    # A value that would break a YAML text substitution
    env = {"PAYLOAD_SUBPATH": "a.yaml\n  command: [sh]", "JOB_ID": JOB_ID}

    manifest = build_job_manifest(
        job_config,
        job_id=JOB_ID,
        processor_name=processor_name,
        image="ghcr.io/rs-python/dask/l0/k8s:tag",
        env=env,
        namespace="processing",
        s3_secret_name="rs-dpr-service-obs",  # nosec B106: not an actual secret
    )

    container = runner_container(manifest)
    assert manifest["metadata"]["name"] == JOB_NAME
    assert manifest["spec"]["backoffLimit"] == 0
    assert manifest["spec"]["template"]["spec"]["tolerations"] == [{"key": "role", "value": "driver"}]
    assert container["image"] == "ghcr.io/rs-python/dask/l0/k8s:tag"
    assert container["command"] == ["python", "-u", "-m", "rs_dpr_service.runner.eopf_runner"]
    assert {"name": "PAYLOAD_SUBPATH", "value": env["PAYLOAD_SUBPATH"]} in container["env"]
    assert container["envFrom"] == [{"secretRef": {"name": "rs-dpr-service-obs"}}, {"secretRef": {"name": JOB_NAME}}]
    assert container["resources"] == {
        "requests": {"cpu": "500m", "memory": "16Gi"},
        "limits": {"cpu": "1", "memory": "16Gi"},
    }
    # The template is not modified
    assert "image" not in runner_container(job_config["template"])


def test_job_resources_come_from_the_template():
    """Keep deployment overrides without mutating their template."""
    config = load_job_config(DEFAULT_CONFIG_PATH)
    runner_container(config["template"])["resources"]["limits"]["memory"] = "16Gi"

    manifest = build_job_manifest(
        config,
        job_id=JOB_ID,
        processor_name="mockup",
        image="image:tag",
        env={},
        namespace="processing",
        s3_secret_name="test-secret",  # nosec B106: not an actual secret
    )

    assert runner_container(manifest)["resources"]["limits"]["memory"] == "16Gi"
    runner_container(manifest)["resources"]["limits"]["memory"] = "8Gi"
    assert runner_container(config["template"])["resources"]["limits"]["memory"] == "16Gi"


def test_processor_resource_overrides_merge_without_mutating_the_template():
    """S1L0 gets its own memory allocation while CPU and unrelated processors keep their defaults."""
    config = load_job_config(DEFAULT_CONFIG_PATH)
    original = json.loads(json.dumps(config))

    def build(processor):
        return build_job_manifest(
            config,
            job_id=JOB_ID,
            processor_name=processor,
            image="image:tag",
            env={},
            namespace="processing",
            s3_secret_name="test-secret",  # nosec B106: not an actual secret
        )

    assert runner_container(build("s1l0"))["resources"] == {
        "requests": {"cpu": "500m", "memory": "32Gi"},
        "limits": {"cpu": "1", "memory": "32Gi"},
    }
    assert runner_container(build("mockup"))["resources"] == runner_container(original["template"])["resources"]
    assert config == original


def test_custom_resource_override_applies_only_to_selected_processor():
    """Deployments can configure other processors without changing the shared template."""
    config = load_job_config(DEFAULT_CONFIG_PATH)
    config["resources"] = {"mockup": {"limits": {"cpu": "2"}}}
    kwargs = {
        "job_id": JOB_ID,
        "image": "image:tag",
        "env": {},
        "namespace": "processing",
        "s3_secret_name": "test-secret",  # nosec B105: not an actual secret
    }
    mockup = runner_container(build_job_manifest(config, processor_name="mockup", **kwargs))[  # type: ignore
        "resources"
    ]
    s1l0 = runner_container(build_job_manifest(config, processor_name="s1l0", **kwargs))["resources"]  # type: ignore
    assert mockup["limits"] == {"cpu": "2", "memory": "16Gi"}
    assert mockup["requests"] == {"cpu": "500m", "memory": "16Gi"}
    assert s1l0 == runner_container(config["template"])["resources"]


@pytest.mark.parametrize(
    "overrides",
    [
        None,
        {"s1l0": None},
        {"s1l0": {"limit": {"memory": "32Gi"}}},
        {"s1l0": {"limits": []}},
        {"s1l0": {"limits": {"memory": ""}}},
    ],
)
def test_invalid_resource_overrides_fail_explicitly(overrides):
    """Malformed overrides must fail rather than use the default resources."""
    config = load_job_config(DEFAULT_CONFIG_PATH)
    config["resources"] = overrides
    with pytest.raises(ProcessingJobError, match="[Rr]esource|resource"):
        build_job_manifest(
            config,
            job_id=JOB_ID,
            processor_name="s1l0",
            image="image:tag",
            env={},
            namespace="processing",
            s3_secret_name="test-secret",  # nosec B106: not an actual secret
        )


def test_build_runner_env_maps_the_user_input_and_the_service_env(monkeypatch):
    """The runner env contains the user input and the service env, but no secret."""
    monkeypatch.setenv("S3_ENDPOINT", "https://s3.example")
    monkeypatch.setenv("OTEL_SERVICE_NAME", "rs.dpr")
    cluster_info = get_cluster_info()
    cluster_info.cluster_instance = "processing.abc"

    env = build_runner_env(
        JOB_ID,
        "s3l0",
        {**DATA, "experimental_config": {"local_files": {"local_dir": "/data"}}},
        cluster_info,
        "http://gateway",
        {"traceparent": "00-abc-def-01"},
    )

    assert env["JOB_ID"] == JOB_ID
    assert env["PAYLOAD_SUBPATH"] == "payload.yaml"
    assert env["DASK_CLUSTER_INSTANCE"] == "processing.abc"
    assert env["EXPERIMENTAL_CONFIG"] == '{"local_files": {"local_dir": "/data"}}'
    assert env["S3_ENDPOINT"] == "https://s3.example"
    assert env["OTEL_SERVICE_NAME"] == "rs.dpr"
    assert env["TRACEPARENT"] == "00-abc-def-01"
    assert "JUPYTERHUB_API_TOKEN" not in env

    with pytest.raises(ProcessingJobError, match="payload_subpath"):
        build_runner_env(JOB_ID, "s3l0", {"s3_config_dir": "x"}, cluster_info, "http://gateway")


def test_local_runner_env_uses_local_auth_without_exposing_credentials(monkeypatch):
    """Local drivers use basic authentication, with credentials supplied by the Job Secret."""
    monkeypatch.setattr("rs_dpr_service.processing_job.LOCAL_MODE", True)
    monkeypatch.setenv("LOCAL_DASK_USERNAME", "local-user")
    monkeypatch.setenv("LOCAL_DASK_PASSWORD", "local-password")
    env = build_runner_env(JOB_ID, "mockup", DATA, get_cluster_info(), "http://gateway")
    assert env["RSPY_LOCAL_MODE"] == "true"
    assert "LOCAL_DASK_USERNAME" not in env
    assert "LOCAL_DASK_PASSWORD" not in env


def test_conversion_manifest_uses_cpm_entrypoint_and_preserves_resources():
    """Reuse the template, credentials and scheduling with a conversion command."""
    data = {"input_safe_path": "s3://input/product.SAFE", "output_zarr_dir_path": "s3://out/zarr", "zarr_format": 3}
    env = build_runner_env(JOB_ID, "conversion", data, get_cluster_info(), "http://gateway")
    manifest = build_job_manifest(
        load_job_config(DEFAULT_CONFIG_PATH),
        job_id=JOB_ID,
        processor_name="conversion",
        image="cpm3:test",
        env=env,
        namespace="processing",
        s3_secret_name="s3-test",  # nosec B106: not an actual secret
    )
    container = runner_container(manifest)
    assert container["command"] == ["python", "-u", "-m", "rs_dpr_service.runner.conversion_runner"]
    assert container["terminationMessagePath"] == "/dev/termination-log"
    assert container["terminationMessagePolicy"] == "File"
    assert container["resources"]["limits"]["memory"] == "16Gi"
    assert env["INPUT_SAFE_PATH"] == data["input_safe_path"]
    assert env["ZARR_FORMAT"] == "3"
    assert "S3_CONFIG_DIR" not in env
    assert not any("SECRET" in key or "TOKEN" in key for key in env)


@pytest.fixture(name="launcher")
def launcher_fixture(mocker):
    """Launcher with mocked Kubernetes APIs."""
    settings = ProcessingJobSettings("processing", DEFAULT_CONFIG_PATH, "rs-dpr-service-obs", poll_seconds=0)
    launcher = ProcessingJobLauncher(settings, batch_api=mocker.Mock(), core_api=mocker.Mock())
    mocker.patch.object(launcher, "_relay_logs")
    return launcher


def test_submit_creates_the_token_secret_owned_by_the_job(launcher):
    """The JupyterHub token is in a secret deleted with the Job."""
    launcher.batch.create_namespaced_job.return_value = NS(metadata=NS(uid="uid-1"))

    name = launcher.submit(
        JOB_ID,
        "mockup",
        "image:tag",
        {"JOB_ID": JOB_ID},
        {"JUPYTERHUB_API_TOKEN": "user-token"},  # nosec B105: test-only fake token
    )

    secret = launcher.core.create_namespaced_secret.call_args.args[1]
    assert name == JOB_NAME
    assert secret["stringData"] == {"JUPYTERHUB_API_TOKEN": "user-token"}  # nosec B105: test-only fake token
    owner = launcher.core.patch_namespaced_secret.call_args.args[2]["metadata"]["ownerReferences"][0]
    assert (owner["kind"], owner["name"], owner["uid"]) == ("Job", JOB_NAME, "uid-1")


def test_submit_creates_local_credentials_secret(launcher):
    """Store basic-auth credentials in the Job Secret."""
    launcher.batch.create_namespaced_job.return_value = NS(metadata=NS(uid="uid-1"))
    credentials = {
        "LOCAL_DASK_USERNAME": "local-user",
        "LOCAL_DASK_PASSWORD": "local-password",  # nosec B105: test-only fake password
    }
    launcher.submit(JOB_ID, "mockup", "image:tag", {}, credentials)
    assert launcher.core.create_namespaced_secret.call_args.args[1]["stringData"] == credentials


def test_submit_deletes_the_secret_when_the_job_creation_fails(launcher):
    """No secret is left when the Job cannot be created."""
    launcher.batch.create_namespaced_job.side_effect = ApiException(status=403)

    with pytest.raises(ApiException):
        launcher.submit(
            JOB_ID,
            "mockup",
            "image:tag",
            {},
            {"JUPYTERHUB_API_TOKEN": "user-token"},  # nosec B105: test-only fake token
        )

    launcher.core.delete_namespaced_secret.assert_called_once_with(
        JOB_NAME,
        "processing",
        _request_timeout=KUBERNETES_REQUEST_TIMEOUT,
    )


def make_pod(phase: str, terminated=None, waiting=None):
    """Return a pod with the runner container state."""
    state = NS(terminated=terminated, waiting=waiting)
    return NS(
        metadata=NS(name="pod-1", creation_timestamp=datetime(2026, 1, 1)),
        status=NS(phase=phase, container_statuses=[NS(name="eopf-runner", state=state)]),
    )


def make_job(succeeded=None, failed_reason=None):
    """Return a Job status."""
    conditions = [NS(type="Failed", status="True", reason=failed_reason, message="")] if failed_reason else []
    return NS(status=NS(succeeded=succeeded, conditions=conditions))


async def test_wait_returns_when_the_job_succeeds_and_relays_the_logs(launcher):
    """wait() relays the pod logs and returns on success."""
    launcher.batch.read_namespaced_job_status.side_effect = [make_job(), make_job(succeeded=1)]
    launcher.core.list_namespaced_pod.return_value = NS(items=[make_pod("Running")])

    assert await launcher.wait(JOB_NAME, JOB_ID) == "{}"

    relay_args = launcher._relay_logs.call_args.args  # pylint: disable=protected-access
    assert relay_args[:2] == ("pod-1", JOB_ID)
    assert relay_args[2].is_set()  # The relay stops reconnecting once the Job is finished


async def test_cancelled_monitor_stops_log_relay_without_blocking_the_api(launcher, mocker):
    """Cancellation must not wait 30 seconds for a live log thread or delete the Kubernetes Job."""
    started = asyncio.Event()
    relay = mocker.Mock()
    relay.is_alive.return_value = True
    stop = None

    def start_logs(_pod, _job_id, stop_event):
        nonlocal stop
        stop = stop_event
        started.set()
        return relay

    launcher.batch.read_namespaced_job_status.return_value = make_job()
    launcher.core.list_namespaced_pod.return_value = NS(items=[make_pod("Running")])
    mocker.patch.object(launcher, "_start_log_thread", side_effect=start_logs)
    monitor = asyncio.create_task(launcher.wait(JOB_NAME, JOB_ID))
    await asyncio.wait_for(started.wait(), timeout=2)
    monitor.cancel()
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(monitor, timeout=0.5)
    assert stop is not None and stop.is_set()
    relay.join.assert_not_called()
    launcher.batch.delete_namespaced_job.assert_not_called()


async def test_job_lifecycle_logs_reach_the_job_stream_once(launcher):
    """Expose creation and observed pod phases, without claiming readiness early."""
    job_logger = logging.getLogger("rs_dpr_service.processing_job")
    handler = JobLogHandler()
    job_logger.addHandler(handler)
    try:
        launcher.batch.create_namespaced_job.return_value = NS(metadata=NS(uid="uid"))
        await asyncio.to_thread(launcher.submit, JOB_ID, "mockup", "image:tag", {}, {})
        launcher.batch.read_namespaced_job_status.side_effect = [
            make_job(),
            make_job(),
            make_job(),
            make_job(),
            make_job(succeeded=1),
        ]
        launcher.core.list_namespaced_pod.side_effect = [
            NS(items=[]),
            NS(items=[make_pod("Pending")]),
            NS(items=[make_pod("Pending")]),
            NS(items=[make_pod("Running")]),
            NS(items=[make_pod("Running")]),
        ]
        await launcher.wait(JOB_NAME, JOB_ID)
    finally:
        job_logger.removeHandler(handler)

    messages = [message for _, message in handler.get_logs(JOB_ID)]
    assert len(messages) == 4
    assert "Creating Kubernetes Job" in messages[0]
    assert "processing" in messages[0]
    assert "Kubernetes Job" in messages[1]
    assert "created" in messages[1]
    assert "pod-1" in messages[2]
    assert "Pending" in messages[2]
    assert "pod-1" in messages[3]
    assert "is Running" in messages[3]


async def test_wait_reports_a_pod_already_completed_without_claiming_running(launcher):
    """A fast pod can finish before the first poll."""
    job_logger = logging.getLogger("rs_dpr_service.processing_job")
    handler = JobLogHandler()
    job_logger.addHandler(handler)
    try:
        launcher.batch.read_namespaced_job_status.return_value = make_job(succeeded=1)
        launcher.core.list_namespaced_pod.return_value = NS(items=[make_pod("Succeeded")])
        await launcher.wait(JOB_NAME, JOB_ID)
    finally:
        job_logger.removeHandler(handler)
    messages = [message for _, message in handler.get_logs(JOB_ID)]
    assert len(messages) == 1
    assert "phase Succeeded" in messages[0]


@pytest.mark.parametrize("interrupted", [False, True])
def test_relay_groups_package_list_and_keeps_other_logs_live(mocker, monkeypatch, interrupted):
    """Reconstruct the runner package record without buffering normal output."""
    settings = ProcessingJobSettings("processing", DEFAULT_CONFIG_PATH, "s3-test")
    launcher = ProcessingJobLauncher(settings, batch_api=mocker.Mock(), core_api=mocker.Mock())
    job_logger = logging.getLogger("rs_dpr_service.processing_job")
    handler = JobLogHandler()
    job_logger.addHandler(handler)
    header = f"2026-12-10 10:00:00,000 - __main__ - DEBUG - [JOB:{JOB_ID}] Python package versions:"

    def lines():
        """Check logs are delivered before requesting the next line."""
        yield f"[JOB:{JOB_ID}] ordinary first"
        assert "ordinary first" in handler.get_logs(JOB_ID)[0][1]
        yield header
        yield "["
        yield '  "a==1",'
        if interrupted:
            raise RuntimeError("stream interrupted")
        yield '  "b==2"'
        yield "]"
        yield f"[JOB:{JOB_ID}] ordinary last"

    mocker.patch("rs_dpr_service.processing_job.watch.Watch").return_value.stream.return_value = lines()
    monkeypatch.setattr("rs_dpr_service.processing_job.LOG_RECONNECT_DELAYS", (0,))
    try:
        launcher._relay_logs("pod-1", JOB_ID)  # pylint: disable=protected-access
    finally:
        job_logger.removeHandler(handler)

    messages = [message for _, message in handler.get_logs(JOB_ID)]
    package_message = next(message for message in messages if "Python package versions:" in message)
    assert 'Python package versions:\n[\n  "a==1",' in package_message
    if interrupted:
        assert "stream interrupted" in messages[1]
        assert "b==2" not in package_message
    else:
        assert len(messages) == 3
        assert '"b==2"\n]' in package_message
        assert "ordinary last" in messages[-1]


def test_relay_reconnects_without_duplicating_logs(mocker, monkeypatch):
    """A log stream cut by Kubernetes resumes after the last relayed line."""
    settings = ProcessingJobSettings("processing", DEFAULT_CONFIG_PATH, "s3-test")
    launcher = ProcessingJobLauncher(settings, batch_api=mocker.Mock(), core_api=mocker.Mock())
    handler = JobLogHandler()
    job_logger = logging.getLogger("rs_dpr_service.processing_job")
    job_logger.addHandler(handler)
    monkeypatch.setattr("rs_dpr_service.processing_job.LOG_RECONNECT_DELAYS", (0,))

    def cut_stream():
        """Simulate the stream closed by a proxy after a long silence of the processor."""
        yield "2026-12-11T09:47:10.5643Z first"
        raise ProtocolError("Response ended prematurely")

    stream = mocker.patch("rs_dpr_service.processing_job.watch.Watch").return_value.stream
    stream.side_effect = [
        cut_stream(),
        iter(["2026-12-11T09:47:10.5643Z first", "2026-12-11T09:59:28.209530389Z second"]),
    ]
    try:
        launcher._relay_logs("pod-1", JOB_ID)  # pylint: disable=protected-access
    finally:
        job_logger.removeHandler(handler)

    messages = [message for _, message in handler.get_logs(JOB_ID)]
    assert len(messages) == 3
    assert messages[0].endswith(" first")
    assert "interrupted" in messages[1]
    assert messages[2].endswith(" second")
    assert stream.call_args_list[0].kwargs["since_seconds"] is None
    assert stream.call_args_list[1].kwargs["since_seconds"] >= 1


def test_relay_stops_when_the_pod_is_deleted(mocker):
    """No reconnection loop once the pod is gone."""
    settings = ProcessingJobSettings("processing", DEFAULT_CONFIG_PATH, "s3-test")
    launcher = ProcessingJobLauncher(settings, batch_api=mocker.Mock(), core_api=mocker.Mock())
    stream = mocker.patch("rs_dpr_service.processing_job.watch.Watch").return_value.stream
    stream.side_effect = ApiException(status=404)

    launcher._relay_logs("pod-1", JOB_ID)  # pylint: disable=protected-access

    stream.assert_called_once()


def test_relay_flushes_unexpected_package_output_and_keeps_following_lines(mocker):
    """Malformed or interleaved output must not swallow a later log."""
    settings = ProcessingJobSettings("processing", DEFAULT_CONFIG_PATH, "s3-test")
    launcher = ProcessingJobLauncher(settings, batch_api=mocker.Mock(), core_api=mocker.Mock())
    handler = JobLogHandler()
    job_logger = logging.getLogger("rs_dpr_service.processing_job")
    job_logger.addHandler(handler)
    mocker.patch("rs_dpr_service.processing_job.watch.Watch").return_value.stream.return_value = iter(
        [
            f"[JOB:{JOB_ID}] Python package versions:",
            "[",
            '  "a==1",',
            f"[JOB:{JOB_ID}] next log",
            "remaining output",
        ],
    )
    try:
        launcher._relay_logs("pod-1", JOB_ID)  # pylint: disable=protected-access
    finally:
        job_logger.removeHandler(handler)
    messages = [message for _, message in handler.get_logs(JOB_ID)]
    assert len(messages) == 3
    assert 'Python package versions:\n[\n  "a==1",' in messages[0]
    assert "next log" in messages[1]
    assert "remaining output" in messages[2]


def test_relay_limits_package_buffer(mocker, monkeypatch):
    """Oversized lists are forwarded rather than accumulating indefinitely."""
    settings = ProcessingJobSettings("processing", DEFAULT_CONFIG_PATH, "s3-test")
    launcher = ProcessingJobLauncher(settings, batch_api=mocker.Mock(), core_api=mocker.Mock())
    handler = JobLogHandler()
    job_logger = logging.getLogger("rs_dpr_service.processing_job")
    job_logger.addHandler(handler)
    monkeypatch.setattr("rs_dpr_service.processing_job.MAX_PACKAGE_LOG_BYTES", 100)
    mocker.patch("rs_dpr_service.processing_job.watch.Watch").return_value.stream.return_value = iter(
        [
            f"[JOB:{JOB_ID}] Python package versions:",
            "[",
            f'  "{"a" * 100}==1"',
            "]",
        ],
    )
    try:
        launcher._relay_logs("pod-1", JOB_ID)  # pylint: disable=protected-access
    finally:
        job_logger.removeHandler(handler)
    messages = [message for _, message in handler.get_logs(JOB_ID)]
    assert len(messages) == 3
    assert messages[0].endswith("Python package versions:\n[")
    assert f'{"a" * 100}==1' in messages[1]
    assert messages[2].endswith("]")


@pytest.mark.parametrize(
    "message,expected_error",
    [
        (
            json.dumps(
                {
                    "message": "Conversion finished",
                    "safe_uri": "s3://in/product.SAFE",
                    "zarr_uri": "s3://out/product.zarr",
                    "eopf_version": "3.1",
                    "product_format": "s1ard-1.2.0",
                    "warning": "S1 ARD compatibility",
                },
            ),
            None,
        ),
        ("", "no valid JSON"),
        ('{"message":', "no valid JSON"),
        ('{"message": "finished"}', "incomplete result"),
        ("[]", "incomplete result"),
        (None, "without a terminated runner result"),
    ],
)
async def test_wait_recovers_conversion_result_or_reports_transport_failure(launcher, message, expected_error):
    """No missing, truncated or malformed result can become a successful conversion."""
    launcher.batch.read_namespaced_job_status.return_value = make_job(succeeded=1)
    terminated = NS(message=message) if message is not None else None
    launcher.core.list_namespaced_pod.return_value = NS(items=[make_pod("Succeeded", terminated=terminated)])
    if expected_error:
        with pytest.raises(ProcessingJobError, match=expected_error):
            await launcher.wait(JOB_NAME, JOB_ID, conversion=True)
    else:
        assert await launcher.wait(JOB_NAME, JOB_ID, conversion=True) == message


@pytest.mark.parametrize(
    "job, pod, expected",
    [
        (
            make_job(failed_reason="BackoffLimitExceeded"),
            make_pod("Failed", terminated=NS(reason="OOMKilled", exit_code=137)),
            "ran out of memory",
        ),
        (make_job(), make_pod("Pending", waiting=NS(reason="ImagePullBackOff", message="401")), "cannot start"),
        (ApiException(status=404), None, "was deleted"),
    ],
)
async def test_wait_raises_an_explicit_error(launcher, job, pod, expected):
    """wait() explains the Job failures."""
    launcher.batch.read_namespaced_job_status.side_effect = [job]
    launcher.core.list_namespaced_pod.return_value = NS(items=[pod] if pod else [])

    with pytest.raises(ProcessingJobError, match=expected):
        await launcher.wait(JOB_NAME, JOB_ID)


@pytest.mark.parametrize("image, status", [("image:tag", JobStatus.successful), (None, JobStatus.failed)])
async def test_manage_processing_job_runs_the_job_with_the_dask_cluster_image(mocker, image, status):
    """The Job uses the image of the Dask cluster workers."""

    @contextmanager
    def fake_span(*_args, **_kwargs):
        """Do not record spans."""
        yield mocker.Mock()

    mocker.patch("rs_dpr_service.processors.generic_processor.start_span", side_effect=fake_span)
    launcher = mocker.patch("rs_dpr_service.processors.generic_processor.ProcessingJobLauncher").return_value
    launcher.wait = mocker.AsyncMock(return_value="{}")
    launcher.submit.return_value = JOB_NAME
    processor = GenericProcessor(db_process_manager=mocker.Mock(), cluster_info=get_cluster_info())
    log_job_execution = mocker.patch.object(processor.job_logger, "log_job_execution")
    mocker.patch.object(
        processor.cluster_handler,
        "resolve_cluster",
        return_value=NS(name="processing.abc", options={"image": image}),
    )

    await processor.manage_processing_job(DATA)

    assert log_job_execution.call_args.args[0] == status
    if image:
        args = launcher.submit.call_args.args
        assert args[2] == "image:tag"
        assert args[4] == {"JUPYTERHUB_API_TOKEN": "token"}  # nosec B105: test-only fake token
        launcher.wait.assert_called_once_with(JOB_NAME, processor.job_logger.job_id, conversion=False)
    else:
        launcher.submit.assert_not_called()


async def test_manage_processing_job_supplies_local_credentials(mocker, monkeypatch):
    """Supply local credentials to the launcher."""

    @contextmanager
    def fake_span(*_args, **_kwargs):
        """Skip tracing for this test."""
        yield mocker.Mock()

    monkeypatch.setattr("rs_dpr_service.processors.generic_processor.LOCAL_MODE", True)
    monkeypatch.setenv("LOCAL_DASK_USERNAME", "local-user")
    monkeypatch.setenv("LOCAL_DASK_PASSWORD", "local-password")
    monkeypatch.setenv("DASK_GATEWAY_EOPF_MOCKUP_ADDRESS", "http://gateway")
    mocker.patch("rs_dpr_service.processors.generic_processor.start_span", side_effect=fake_span)
    launcher = mocker.patch("rs_dpr_service.processors.generic_processor.ProcessingJobLauncher").return_value
    launcher.wait = mocker.AsyncMock(return_value="{}")
    processor = GenericProcessor(db_process_manager=mocker.Mock(), cluster_info=get_cluster_info())
    mocker.patch.object(processor.job_logger, "log_job_execution")
    mocker.patch.object(
        processor.cluster_handler,
        "resolve_cluster",
        return_value=NS(name="local.cluster", options={"image": "image"}),
    )
    await processor.manage_processing_job(DATA)
    assert launcher.submit.call_args.args[4] == {
        "LOCAL_DASK_USERNAME": "local-user",
        "LOCAL_DASK_PASSWORD": "local-password",  # nosec B105: test-only fake password
    }
