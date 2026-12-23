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
Run EOPF processors and SAFE conversions in Kubernetes Jobs: one Job per execution.

The Job runs rs_dpr_service.runner.eopf_runner, the EOPF driver, which connects to the existing
Dask cluster of the processor. rs-dpr-service creates the Job, follows its status and its logs,
and deletes it on cancellation. Conversions instead run conversion_runner with a local threaded scheduler.
"""

import asyncio
import copy
import json
import logging
import os
import re
import threading
import time
from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import yaml
from kubernetes import client, config, watch
from kubernetes.client.exceptions import ApiException

from rs_dpr_service.dask.call_dask import ClusterInfo
from rs_dpr_service.utils.executors import run_blocking
from rs_dpr_service.utils.logging import Logging
from rs_dpr_service.utils.settings import LOCAL_MODE

logger = Logging.default(__name__)

# Logger of the Job pod log lines. rs_dpr_service.main attaches the job log handler to it.
POD_LOGS_LOGGER = "rs_dpr_service.processing_job.pod_logs"
pod_logger = logging.getLogger(POD_LOGS_LOGGER)

DEFAULT_CONFIG_PATH = Path(__file__).parent.parent / "config" / "processing_job.yaml"

CONTAINER_NAME = "eopf-runner"
RUNNER_COMMAND = ["python", "-u", "-m", "rs_dpr_service.runner.eopf_runner"]
CONVERSION_COMMAND = ["python", "-u", "-m", "rs_dpr_service.runner.conversion_runner"]
CONVERSION_RESULT_PATH = "/dev/termination-log"

# Bound buffering of the runner's multiline package list.
MAX_PACKAGE_LOG_BYTES = 1024 * 1024

# The log stream can be cut by the API server or a proxy, e.g. after a long silence of the processor:
# reconnect with these delays (the last one is repeated) until the Job ends.
LOG_RECONNECT_DELAYS = (1, 2, 5, 10, 30)
# Seconds of logs requested again on reconnection, on top of the disconnection time.
LOG_RESUME_MARGIN = 5
KUBERNETES_REQUEST_TIMEOUT = (5, 30)
LOG_TIMESTAMP = re.compile(r"(\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d)(?:\.(\d{1,9}))?Z")


# Container waiting reasons that Kubernetes retries forever: fail the processing instead of waiting.
FATAL_WAITING_REASONS = ["ImagePullBackOff", "InvalidImageName", "CreateContainerConfigError", "CreateContainerError"]

# Environment variables of the service copied to the runner when they are set
COPIED_ENV_VARS = ("S3_ENDPOINT", "S3_REGION", "PREFECT_BUCKET_NAME", "PREFECT_BUCKET_FOLDER", "TEMPO_ENDPOINT")


class ProcessingJobError(RuntimeError):
    """The processing Kubernetes Job failed or could not be run."""


def _is_package_log_line(line: str, *, first: bool) -> bool:
    """Recognize the opening bracket, a package string, or the closing bracket."""
    stripped = line.strip()
    if first:
        return stripped == "["
    if stripped == "]":
        return True
    try:
        return isinstance(json.loads(stripped.removesuffix(",")), str)
    except json.JSONDecodeError:
        return False


def _emit_pod_log(lines: list[str], job_tag: str):
    """Keep the original job tag for the SSE log handler."""
    message = "\n".join(lines)
    pod_logger.info(message if job_tag in message else f"{job_tag} {message}")


def _split_log_timestamp(line: str) -> tuple[str | None, str]:
    """Split a Kubernetes timestamped log line into a sortable timestamp and the original line."""
    stamp, separator, message = line.partition(" ")
    match = LOG_TIMESTAMP.fullmatch(stamp)
    if not separator or not match:
        return None, line
    # Kubernetes trims the trailing zeros of the nanoseconds: pad them to compare the timestamps as strings
    return f"{match[1]}.{(match[2] or '').ljust(9, '0')}", message


class _PodLogCursor:
    """Position in the runner logs, to resume a log stream without relaying a line twice."""

    def __init__(self):
        self.last_timestamp: str | None = None
        self.last_received = 0.0

    def since_seconds(self) -> int | None:
        """Logs to request again: all of them first, then from shortly before the last received line."""
        if not self.last_timestamp:
            return None
        return max(1, int(time.monotonic() - self.last_received) + LOG_RESUME_MARGIN)

    def read(self, raw_line: str) -> str | None:
        """Return the line without its timestamp, or None if it was already read."""
        timestamp, line = _split_log_timestamp(raw_line)
        if timestamp and self.last_timestamp and timestamp <= self.last_timestamp:
            return None
        self.last_timestamp = timestamp or self.last_timestamp
        self.last_received = time.monotonic()
        return line


class _PodLogGrouper:
    """Forward runner log lines, grouping the multiline package list into a single log."""

    def __init__(self, job_tag: str):
        self.job_tag = job_tag
        self.package_lines: list[str] = []
        self.package_bytes = 0

    def add(self, line: str):
        """Forward a line, or buffer it while it belongs to the package list."""
        size = len(line.encode("utf-8")) + 1
        if (
            self.package_lines
            and _is_package_log_line(line, first=len(self.package_lines) == 1)
            and self.package_bytes + size <= MAX_PACKAGE_LOG_BYTES
        ):
            self.package_lines.append(line)
            self.package_bytes += size
            if line.strip() == "]":
                self.flush()
            return
        self.flush()
        if self.job_tag in line and line.endswith("Python package versions:"):
            self.package_lines.append(line)
            self.package_bytes = size - 1
            return
        _emit_pod_log([line], self.job_tag)

    def flush(self):
        """Forward the buffered package list lines."""
        if self.package_lines:
            _emit_pod_log(self.package_lines, self.job_tag)
            self.package_lines.clear()


@dataclass
class ProcessingJobSettings:
    """
    Deployment settings of the processing Jobs.

    Attributes:
        namespace: namespace of the Jobs, which must contain the S3 secret and the image pull secrets
        config_path: path of the Job template configuration
        s3_secret_name: secret with the S3_ACCESSKEY and S3_SECRETKEY keys used by the runner
        poll_seconds: delay between two Job status checks
    """

    namespace: str
    config_path: Path
    s3_secret_name: str
    poll_seconds: float = 5.0

    @classmethod
    def from_env(cls) -> "ProcessingJobSettings":
        """Read the settings from the environment variables."""
        s3_secret_name = os.environ.get("DPR_PROCESSING_JOB_S3_SECRET", "")
        if not s3_secret_name:
            raise ProcessingJobError("DPR_PROCESSING_JOB_S3_SECRET is not set")
        return cls(
            namespace=os.environ.get("DPR_PROCESSING_JOB_NAMESPACE", "processing"),
            config_path=Path(os.environ.get("DPR_PROCESSING_JOB_CONFIG", DEFAULT_CONFIG_PATH)),
            s3_secret_name=s3_secret_name,
            poll_seconds=float(os.environ.get("DPR_PROCESSING_JOB_POLL_SECONDS", "5")),
        )


def k8s_job_name(job_id: str) -> str:
    """Return the deterministic Kubernetes name (Job and Secret) of a dpr-service job."""
    name = re.sub(r"[^a-z0-9-]+", "-", f"dpr-{job_id}".lower()).strip("-")
    return name[:63].rstrip("-")


def load_job_config(path: Path) -> dict:
    """Load and check the Job template configuration."""
    with open(path, encoding="utf-8") as opened:
        job_config = yaml.safe_load(opened) or {}
    template = job_config.get("template")
    if not isinstance(template, dict) or template.get("kind") != "Job":
        raise ProcessingJobError(f"{str(path)!r} must contain a 'template' Kubernetes Job")
    return job_config


def apply_resource_overrides(container: dict, job_config: dict, processor_name: str):
    """Merge per-processor requests and limits into the runner's template resources."""
    overrides = job_config.get("resources", {})
    if not isinstance(overrides, dict):
        raise ProcessingJobError("Processing Job 'resources' must be a mapping by processor name")
    for processor, resources in overrides.items():
        if not isinstance(resources, dict) or not resources or set(resources) - {"requests", "limits"}:
            raise ProcessingJobError(f"Invalid resource override for processor {processor!r}: expected requests/limits")
        for kind, values in resources.items():
            if not isinstance(values, dict) or not values:
                raise ProcessingJobError(f"Resource override {processor!r}.{kind} must be a non-empty mapping")
            for resource, value in values.items():
                invalid_name = not isinstance(resource, str) or not resource
                invalid_value = isinstance(value, bool) or not isinstance(value, (str, int, float))
                if invalid_name or invalid_value or (isinstance(value, str) and not value.strip()):
                    raise ProcessingJobError(f"Invalid resource quantity for {processor!r}.{kind}.{resource}")
    if processor_name in overrides:
        target = container.setdefault("resources", {})
        for kind, values in overrides[processor_name].items():
            target.setdefault(kind, {}).update(values)


def build_runner_env(
    job_id: str,
    processor_name: str,
    data: dict,
    cluster_info: ClusterInfo,
    dask_gateway_address: str,
    trace_carrier: dict[str, str] | None = None,
) -> dict[str, str]:
    """
    Return the environment variables of the runner, except the secrets.

    Args:
        job_id: dpr-service job id, used in the runner logs and the report directory
        processor_name: dpr-service processor name
        data: user input of the processing (s3_config_dir, payload_subpath, s3_report_dir, ...)
        cluster_info: resolved Dask cluster, with its instance name
        dask_gateway_address: Dask Gateway address
        trace_carrier: OpenTelemetry context (traceparent, tracestate) of the caller
    """
    try:
        env = {
            "JOB_ID": job_id,
            "PROCESSOR_NAME": processor_name,
            "RSPY_LOCAL_MODE": "true" if LOCAL_MODE else "false",
            "DASK_GATEWAY_ADDRESS": dask_gateway_address,
            "DASK_CLUSTER_INSTANCE": cluster_info.cluster_instance or "",
            "DASK_CLUSTER_LABEL": cluster_info.cluster_label,
        }
        if processor_name == "conversion":
            env.update(
                INPUT_SAFE_PATH=data["input_safe_path"],
                OUTPUT_ZARR_DIR_PATH=data["output_zarr_dir_path"],
                ZARR_FORMAT=str(data.get("zarr_format", 2)),
            )
        else:
            env.update(
                S3_CONFIG_DIR=data["s3_config_dir"],
                PAYLOAD_SUBPATH=data["payload_subpath"],
                S3_REPORT_DIR=data["s3_report_dir"],
            )
    except KeyError as error:
        raise ProcessingJobError(f"Missing processing input: {error}") from error
    if experimental_config := data.get("experimental_config"):
        env["EXPERIMENTAL_CONFIG"] = json.dumps(experimental_config)
    for key in COPIED_ENV_VARS:
        if value := os.environ.get(key):
            env[key] = value
    for key, value in os.environ.items():
        if key.startswith("OTEL_"):
            env[key] = value
    for key, value in (trace_carrier or {}).items():
        env[key.upper()] = value
    return env


def build_job_manifest(  # pylint: disable=too-many-arguments
    job_config: dict,
    *,
    job_id: str,
    processor_name: str,
    image: str,
    env: dict[str, str],
    namespace: str,
    s3_secret_name: str,
) -> dict:
    """
    Return the Job manifest: the configured template with the fields of this processing.

    The values are set in the parsed manifest, never substituted in the YAML text, so the user input
    cannot change the manifest structure.
    """
    manifest = copy.deepcopy(job_config["template"])
    name = k8s_job_name(job_id)
    labels = {
        "rs-python.eu/dpr-job-id": name.removeprefix("dpr-"),
        "rs-python.eu/dpr-processor": processor_name,
        "app.kubernetes.io/component": CONTAINER_NAME,
        "app.kubernetes.io/managed-by": "rs-dpr-service",
    }

    metadata = manifest.setdefault("metadata", {})
    metadata["name"] = name
    metadata["namespace"] = namespace
    metadata.setdefault("labels", {}).update(labels)

    pod_template = manifest.setdefault("spec", {}).setdefault("template", {})
    pod_template.setdefault("metadata", {}).setdefault("labels", {}).update(labels)
    pod_spec = pod_template.setdefault("spec", {})
    containers = pod_spec.setdefault("containers", [])
    container = next((item for item in containers if item.get("name") == CONTAINER_NAME), None)
    if container is None:
        container = {"name": CONTAINER_NAME}
        containers.insert(0, container)

    apply_resource_overrides(container, job_config, processor_name)
    container["image"] = image
    container["command"] = CONVERSION_COMMAND if processor_name == "conversion" else RUNNER_COMMAND
    if processor_name == "conversion":
        container["terminationMessagePath"] = CONVERSION_RESULT_PATH
        container["terminationMessagePolicy"] = "File"
    container.pop("args", None)
    # Keep the static env vars of the template, unless this processing sets them
    container["env"] = [item for item in container.get("env", []) if item.get("name") not in env]
    container["env"] += [{"name": key, "value": value} for key, value in env.items()]
    container["envFrom"] = [
        *container.get("envFrom", []),
        {"secretRef": {"name": s3_secret_name}},
        {"secretRef": {"name": name}},
    ]
    return manifest


def describe_pod_failure(pod: Any) -> str:
    """Return the termination or waiting reason of the runner container, if any."""
    for status in (pod.status.container_statuses or []) if pod and pod.status else []:
        if status.name != CONTAINER_NAME:
            continue
        if terminated := status.state.terminated:
            if terminated.reason == "OOMKilled":
                return (
                    "the EOPF driver ran out of memory (OOMKilled). Increase the driver memory "
                    "in the processing Job template"
                )
            return f"container terminated with exit code {terminated.exit_code} ({terminated.reason})"
        if waiting := status.state.waiting:
            return f"{waiting.reason}: {waiting.message}"
    return ""


class ProcessingJobLauncher:
    """Create, follow and delete the processing Kubernetes Jobs."""

    def __init__(
        self,
        settings: ProcessingJobSettings | None = None,
        batch_api: client.BatchV1Api | None = None,
        core_api: client.CoreV1Api | None = None,
    ):
        self.settings = settings or ProcessingJobSettings.from_env()
        if batch_api is None or core_api is None:
            load_kubernetes_config()
        self.batch = batch_api or client.BatchV1Api()
        self.core = core_api or client.CoreV1Api()

    def submit(
        self,
        job_id: str,
        processor_name: str,
        image: str,
        env: dict[str, str],
        credentials: dict[str, str],
    ) -> str:
        """
        Create the Job and its secret. Return the Job name.

        The secret is owned by the Job, so Kubernetes deletes it with the Job.
        """
        namespace = self.settings.namespace
        manifest = build_job_manifest(
            load_job_config(self.settings.config_path),
            job_id=job_id,
            processor_name=processor_name,
            image=image,
            env=env,
            namespace=namespace,
            s3_secret_name=self.settings.s3_secret_name,
        )
        name = manifest["metadata"]["name"]
        secret = {
            "apiVersion": "v1",
            "kind": "Secret",
            "type": "Opaque",
            "metadata": {"name": name, "namespace": namespace, "labels": manifest["metadata"]["labels"]},
            "stringData": credentials,
        }
        logger.info(f"[JOB:{job_id}] Creating Kubernetes Job {name!r} in namespace {namespace!r}")
        # Create the secret first, else the pod could start without it
        self.core.create_namespaced_secret(namespace, secret, _request_timeout=KUBERNETES_REQUEST_TIMEOUT)
        try:
            job = self.batch.create_namespaced_job(namespace, manifest, _request_timeout=KUBERNETES_REQUEST_TIMEOUT)
            owner = {"apiVersion": "batch/v1", "kind": "Job", "name": name, "uid": job.metadata.uid}
            self.core.patch_namespaced_secret(
                name,
                namespace,
                {"metadata": {"ownerReferences": [owner]}},
                _request_timeout=KUBERNETES_REQUEST_TIMEOUT,
            )
        except Exception:
            self._delete(name, ignore_errors=True)
            raise
        logger.info(f"[JOB:{job_id}] Kubernetes Job {name!r} created with image {image!r}")
        return name

    async def wait(self, name: str, job_id: str, *, conversion: bool = False) -> str:
        """
        Wait for the end of the Job and relay the logs of its pod.

        Each status snapshot uses a Kubernetes pool thread only during the API calls. The
        asynchronous polling delay releases the event loop so other monitors and HTTP requests
        can run; pod logs are followed separately by a dedicated log thread.

        Raises:
            ProcessingJobError: the Job failed, was deleted, or its pod cannot start.
        """
        log_thread: threading.Thread | None = None
        stop_logs = threading.Event()
        observed_pod = None
        running_pod = None
        try:
            while True:
                job, pod = await run_blocking("kubernetes", self._poll, name)

                if pod and pod.metadata.name != observed_pod:
                    observed_pod = pod.metadata.name
                    logger.info(f"[JOB:{job_id}] Kubernetes pod {observed_pod!r} observed: phase {pod.status.phase}")
                if pod and pod.status.phase == "Running" and pod.metadata.name != running_pod:
                    running_pod = pod.metadata.name
                    logger.info(f"[JOB:{job_id}] Kubernetes pod {running_pod!r} is Running")

                if log_thread is None:
                    log_thread = self._start_log_thread(pod, job_id, stop_logs)

                if job.status.succeeded:
                    return self._conversion_result(pod) if conversion else str({})
                self._check_job_failed(name, job, pod)
                if pod and pod.status.phase == "Pending":
                    await run_blocking("kubernetes", self._check_pod_can_start, name, pod)
                # Do not keep a polling thread occupied between status checks.
                await asyncio.sleep(self.settings.poll_seconds)
        finally:
            # Give the relay time to finish without blocking the event loop; skip the wait on cancellation.
            try:
                task = asyncio.current_task()
                if log_thread and task and not task.cancelling():
                    loop = asyncio.get_running_loop()
                    deadline = loop.time() + 30
                    while log_thread.is_alive() and loop.time() < deadline:
                        await asyncio.sleep(0.05)
            finally:
                stop_logs.set()

    def _poll(self, name: str) -> tuple[Any, Any]:
        """Read one status snapshot without holding a thread between polls."""
        job = self._read_job_status(name)
        pod = self._get_pod(name)
        return job, pod

    @staticmethod
    def _conversion_result(pod: Any) -> str:
        """Read a successful conversion result without parsing its logs."""
        statuses = pod.status.container_statuses or [] if pod and pod.status else []
        terminated = next((status.state.terminated for status in statuses if status.name == CONTAINER_NAME), None)
        if not terminated:
            raise ProcessingJobError("Conversion Job completed without a terminated runner result")
        message = terminated.message or ""
        try:
            result = json.loads(message)
        except json.JSONDecodeError as error:
            raise ProcessingJobError("Conversion Job returned no valid JSON result") from error
        required = ("message", "eopf_version", "safe_uri", "zarr_uri")
        if not isinstance(result, dict) or any(not isinstance(result.get(key), str) for key in required):
            raise ProcessingJobError("Conversion Job returned an incomplete result")
        return message

    def _read_job_status(self, name: str) -> Any:
        """Read the Job status and explain deletion."""
        try:
            return self.batch.read_namespaced_job_status(
                name,
                self.settings.namespace,
                _request_timeout=KUBERNETES_REQUEST_TIMEOUT,
            )
        except ApiException as error:
            if error.status == 404:
                raise ProcessingJobError(f"Kubernetes Job {name!r} was deleted") from error
            raise

    def _start_log_thread(self, pod: Any, job_id: str, stop: threading.Event) -> threading.Thread | None:
        """Start relaying logs once the pod has started."""
        if not pod or pod.status.phase not in ("Running", "Succeeded", "Failed"):
            return None
        thread = threading.Thread(target=self._relay_logs, args=(pod.metadata.name, job_id, stop), daemon=True)
        thread.start()
        return thread

    @staticmethod
    def _check_job_failed(name: str, job: Any, pod: Any):
        """Raise an explicit error when Kubernetes marks the Job failed."""
        failed = next(
            (cond for cond in job.status.conditions or [] if cond.type == "Failed" and cond.status == "True"),
            None,
        )
        if failed:
            reason = describe_pod_failure(pod) or f"{failed.reason}: {failed.message}"
            raise ProcessingJobError(f"Kubernetes Job {name!r} failed: {reason}")

    def delete(self, job_id: str) -> bool:
        """Delete the Job of a dpr-service job, which stops its pod. Return False if not found."""
        return self._delete(k8s_job_name(job_id))

    def _delete(self, name: str, ignore_errors: bool = False) -> bool:
        namespace = self.settings.namespace
        found = False
        for delete in (
            lambda: self.batch.delete_namespaced_job(
                name,
                namespace,
                propagation_policy="Background",
                _request_timeout=KUBERNETES_REQUEST_TIMEOUT,
            ),
            lambda: self.core.delete_namespaced_secret(name, namespace, _request_timeout=KUBERNETES_REQUEST_TIMEOUT),
        ):
            try:
                delete()
                found = True
            except ApiException as error:
                if error.status != 404 and not ignore_errors:
                    raise
        return found

    def _get_pod(self, name: str) -> Any:
        pods = self.core.list_namespaced_pod(
            self.settings.namespace,
            label_selector=f"batch.kubernetes.io/job-name={name}",
            _request_timeout=KUBERNETES_REQUEST_TIMEOUT,
        ).items
        # backoffLimit is 0, but a pod can be replaced if its node disappears: follow the newest one
        return max(pods, key=lambda pod: pod.metadata.creation_timestamp, default=None)

    def _check_pod_can_start(self, name: str, pod: Any):
        if not pod or pod.status.phase != "Pending":
            return
        for status in pod.status.container_statuses or []:
            if status.state.waiting and status.state.waiting.reason in FATAL_WAITING_REASONS:
                self._delete(name, ignore_errors=True)
                raise ProcessingJobError(f"Kubernetes Job {name!r} cannot start: {describe_pod_failure(pod)}")

    def _relay_logs(self, pod_name: str, job_id: str, stop: threading.Event | None = None):
        """Send the runner log lines to the job log stream, reconnecting until the container ends."""
        job_tag = f"[JOB:{job_id}]"
        stop = stop or threading.Event()
        grouper = _PodLogGrouper(job_tag)
        cursor = _PodLogCursor()
        failures = 0
        try:
            while not stop.is_set():
                try:
                    for line in self._read_new_logs(pod_name, cursor):
                        failures = 0
                        grouper.add(line)
                    return  # Kubernetes ends a followed log stream when the container terminates
                except Exception as error:  # pylint: disable=broad-exception-caught
                    if isinstance(error, ApiException) and getattr(error, "status", None) in (400, 404):
                        return  # The pod or its container no longer exists
                    delay = LOG_RECONNECT_DELAYS[min(failures, len(LOG_RECONNECT_DELAYS) - 1)]
                    logger.warning(f"{job_tag} Log stream of pod {pod_name!r} interrupted ({error}), retry in {delay}s")
                failures += 1
                stop.wait(delay)
        finally:
            grouper.flush()

    def _read_new_logs(self, pod_name: str, cursor: _PodLogCursor) -> Iterator[str]:
        """Follow the runner logs from the cursor, skipping the lines already read."""
        for raw_line in watch.Watch().stream(
            self.core.read_namespaced_pod_log,
            name=pod_name,
            namespace=self.settings.namespace,
            container=CONTAINER_NAME,
            follow=True,
            timestamps=True,
            since_seconds=cursor.since_seconds(),
            _request_timeout=KUBERNETES_REQUEST_TIMEOUT,
        ):
            line = cursor.read(raw_line)
            if line is not None:
                yield line


def load_kubernetes_config():
    """Use the service account of the pod, or the local kube config for debugging."""
    try:
        config.load_incluster_config()
    except config.ConfigException:
        config.load_kube_config()
