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
This module contains the code that is related to dask and/or sent to the dask workers.
Avoid import unnecessary dependencies here.
"""

import hashlib
import importlib
import json
import logging
import os
import re
import select
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import time
import uuid
import zipfile
from collections import deque
from collections.abc import Callable
from contextlib import contextmanager, nullcontext
from dataclasses import dataclass
from importlib import reload
from io import BytesIO
from pathlib import Path

from distributed.client import Client as DaskClient
from distributed.diagnostics.plugin import SchedulerPlugin, WorkerPlugin
from opentelemetry.trace.span import SpanContext

from rs_dpr_service.utils import settings
from rs_dpr_service.utils.init_opentelemetry import (
    init_traces,
    start_span,
)
from rs_dpr_service.utils.logging import EOPF_OUTPUT_LOG_ATTR
from rs_dpr_service.utils.runtime import (
    copy_environment,
    describe_exit_code,
    format_bytes,
    get_memory_limit,
    ignore_eopf_warnings,
    set_aws_env,
)

# Don't use rs_dpr_service.utils.logging, it's not forwarded to the client
logger = logging.getLogger(__name__)
logger.setLevel(logging.DEBUG)

# Env vars of the S3 bucket credentials, used by the SAFE to Zarr conversion
S3_ENV_VARS = ("S3_ACCESSKEY", "S3_SECRETKEY", "S3_ENDPOINT", "S3_REGION")

# Number of subprocess output lines merged into a single forwarded log record, and the
# max time a buffered line waits before being flushed anyway.
LOG_BATCH_SIZE = 50
LOG_BATCH_INTERVAL_SECONDS = 1

# Number of last subprocess output lines repeated in the error message when the subprocess fails
LOG_TAIL_SIZE = 20

# Default number of threads of the dask scheduler used by EOPF in the SAFE to Zarr conversion subprocess
# (DASK_NUM_WORKERS env var, kept if already set in the dask worker environment). EOPF reads each measurement
# TIFF of a SAFE product in a single chunk, e.g. ~3.7 GiB in memory for the biggest S1 IW SLC products: with
# one thread per CPU, several TIFFs are loaded at the same time and can exceed the memory of the worker pod.
CONVERSION_DASK_NUM_WORKERS = "1"


def log_worker_resources(job_id: str, directory: str, role: str = "Dask worker"):
    """
    Log the container memory limit and free disk space.

    Args:
        job_id: job id
        directory: working directory, on the disk where the processing writes its local files
        role: process description in the diagnostic
    """
    try:
        memory_limit = get_memory_limit()
        memory = format_bytes(memory_limit) if memory_limit else "no limit"
        disk = shutil.disk_usage(directory)
        logger.info(
            f"[JOB:{job_id}] {role} {get_ip_address()!r} resources: container memory limit: {memory}, "
            f"free disk space in {directory!r}: {format_bytes(disk.free)} / {format_bytes(disk.total)}",
        )
    except Exception as exception:  # pylint: disable=broad-exception-caught
        logger.debug(f"[JOB:{job_id}] Cannot read the {role.lower()} resources: {exception}")


def _should_flush_log_batch(batch: list[str], last_flush: float) -> bool:
    """Return True if the buffered batch is full, or non-empty and waiting long enough."""
    if not batch:
        return False
    if len(batch) >= LOG_BATCH_SIZE:
        return True
    return (time.monotonic() - last_flush) >= LOG_BATCH_INTERVAL_SECONDS


def _flush_log_batch(job_id: str, batch: list[str]) -> None:
    """Log buffered subprocess output lines as a single record, then clear the buffer."""
    if batch:
        joined = "\n".join(batch)
        # The EOPF lines already have their own "date - logger - LEVEL - " prefix: flag the record
        # so the rs-dpr-service log stream sends them as they are.
        logger.info(f"[JOB:{job_id}] {joined}", extra={EOPF_OUTPUT_LOG_ATTR: True})
        batch.clear()


def forward_subprocess_output(
    proc: subprocess.Popen,
    job_id: str,
    on_line: Callable[[str], str] | None = None,
) -> deque[str]:
    """
    Forward the subprocess output (proc.stdout, in text mode) to the job log stream, live.

    The lines are forwarded by batches: one dask log record per line floods the rs-dpr-service caller
    (Client.forward_logging() re-processes every record live). The lines forwarded before a dask worker
    death are already on the caller side, so they are not lost.

    Args:
        proc: running subprocess
        job_id: job id
        on_line: called for each raw output line (with its line ending), returns the line to forward

    Returns:
        The last LOG_TAIL_SIZE non-empty forwarded lines.
    """
    tail: deque[str] = deque(maxlen=LOG_TAIL_SIZE)

    # Use select() so we can periodically check whether the buffered batch is due for a time-based flush,
    # even while no new line has arrived yet (readline() alone would block for as long as the processor
    # stays quiet, which could delay a partial batch by a very long time).
    batch: list[str] = []
    last_flush = time.monotonic()
    while proc.stdout:
        ready, _, _ = select.select([proc.stdout], [], [], LOG_BATCH_INTERVAL_SECONDS)
        if ready:
            line = proc.stdout.readline()
            if line == "":
                break
            if on_line:
                line = on_line(line)

            # Buffer non-empty lines
            line = line.rstrip()
            if line:
                batch.append(line)
                tail.append(line)

        # Flush once the batch is full, or once it's been waiting long enough
        if _should_flush_log_batch(batch, last_flush):
            _flush_log_batch(job_id, batch)
            last_flush = time.monotonic()

    # Flush the remaining buffered lines, if any
    _flush_log_batch(job_id, batch)
    return tail


def format_output_tail(tail: deque[str] | list[str]) -> str:
    """Return the last subprocess output lines to append to an error message."""
    if not tail:
        return " No output."
    return f" Last {len(tail)} output lines:\n" + "\n".join(tail)


def get_ip_address() -> str:
    """Return IP address, see: https://stackoverflow.com/a/166520"""
    return socket.gethostbyname(socket.gethostname())


# Files of this project uploaded to the dask workers, and associated name in the zip archive
_UPLOADED_FILES = (
    "__init__.py",
    "s1_slc_s1ard_format.py",
    "safe_to_zarr.py",
    "dask/__init__.py",
    "dask/call_dask.py",
    "dask/storage_access_check.py",
    "utils/__init__.py",
    "utils/init_opentelemetry.py",
    "utils/logging.py",
    "utils/probes.py",
    "utils/runtime.py",
    "utils/settings.py",
)

# Fixed timestamp of the zip entries, so the zip content (and name) only depends on the source code
_ZIP_DATE_TIME = (1980, 1, 1, 0, 0, 0)


def _uploaded_module_names(package_name: str) -> list[str]:
    """Return the names of the modules contained in the uploaded zip, parent packages first."""
    names = []
    for relative_path in _UPLOADED_FILES:
        parts = relative_path.removesuffix(".py").split("/")
        if parts[-1] == "__init__":
            parts.pop()
        names.append(".".join([package_name, *parts]))
    return sorted(names)


def build_module_zip() -> tuple[str, bytes]:
    """
    Build the zip of this project uploaded to the dask workers.

    The zip is built in memory with fixed entry timestamps, so the same source code always gives the same
    zip content. Its name contains a hash of this content, e.g. "rs_dpr_service-0123456789abcdef.zip".

    Returns:
        zip file name and content
    """
    # Root of the current project
    root = Path(__file__).parent.parent
    package_name = root.name  # should be "rs_dpr_service"

    buffer = BytesIO()
    with zipfile.ZipFile(buffer, "w", zipfile.ZIP_DEFLATED) as zipped:
        for relative_path in _UPLOADED_FILES:
            info = zipfile.ZipInfo(f"{package_name}/{relative_path}", date_time=_ZIP_DATE_TIME)
            info.compress_type = zipfile.ZIP_DEFLATED
            zipped.writestr(info, (root / relative_path).read_bytes())
    data = buffer.getvalue()
    return f"{package_name}-{hashlib.sha256(data).hexdigest()[:16]}.zip", data


def make_module_install_plugins(
    zip_filename: str,
    data: bytes,
    module_names: list[str],
) -> tuple[SchedulerPlugin, WorkerPlugin]:
    """
    Return the dask scheduler and worker plugins that install the zip of this project on the scheduler and workers.

    The scheduler needs this project too: it unpickles the task graphs, which reference its functions.

    The plugin classes are defined in this function so cloudpickle sends them by value: the dask scheduler and
    workers can unpickle them before this module is installed on them.

    On the scheduler and on each worker, the plugin:
      - writes the zip in the local directory, atomically (temporary file + rename), and only if it's missing,
        so a zip read by a running task or subprocess is never truncated nor removed;
      - puts the zip first in sys.path;
      - reloads the modules of the zip only if they were loaded from another file (e.g. a previous version).
        Modules already loaded from this zip are not reloaded, so the tasks that are running are not disturbed.

    Zips of previous versions are kept: tasks of a previous version may still use them.

    Args:
        zip_filename: zip file name, containing the hash of its content
        data: zip content
        module_names: names of the modules contained in the zip, parent packages first

    Returns:
        scheduler plugin, worker plugin
    """

    def install(local_directory: str, zip_filename: str, data: bytes, module_names: list[str]):
        """Write the zip in the local directory and import the modules from it."""
        zip_path = os.path.join(local_directory, zip_filename)
        if not (os.path.isfile(zip_path) and os.path.getsize(zip_path) == len(data)):
            tmp_path = f"{zip_path}.{uuid.uuid4().hex}.tmp"
            with open(tmp_path, "wb") as tmp_file:
                tmp_file.write(data)
                tmp_file.flush()
                os.fsync(tmp_file.fileno())
            os.replace(tmp_path, zip_path)

        if zip_path in sys.path:
            sys.path.remove(zip_path)
        sys.path.insert(0, zip_path)
        importlib.invalidate_caches()

        # Reload the modules of the zip already loaded from another file, parent packages first. The modules
        # already loaded from this zip are not reloaded: it would disturb the tasks that use them.
        for name in module_names:
            module = sys.modules.get(name)
            if module is not None and not str(getattr(module, "__file__", "") or "").startswith(zip_path + os.sep):
                importlib.reload(module)
        # Import the root package, the other modules are imported when needed
        importlib.import_module(module_names[0])

    class InstallModuleSchedulerPlugin(SchedulerPlugin):
        """Install the rs_dpr_service zip on the dask scheduler."""

        # Registering a plugin with the name of an already registered one does nothing
        idempotent = True

        def __init__(self, zip_filename: str, data: bytes, module_names: list[str]):
            self.zip_filename = zip_filename
            self.data = data
            self.module_names = module_names

        async def start(self, scheduler):
            """Install the zip on the scheduler."""
            install(scheduler.local_directory, self.zip_filename, self.data, self.module_names)

    class InstallModuleWorkerPlugin(WorkerPlugin):
        """Install the rs_dpr_service zip on a dask worker."""

        # Registering a plugin with the name of an already registered one does nothing
        idempotent = True

        def __init__(self, zip_filename: str, data: bytes, module_names: list[str]):
            self.zip_filename = zip_filename
            self.data = data
            self.module_names = module_names

        def setup(self, worker):
            """Install the zip on the worker."""
            install(worker.local_directory, self.zip_filename, self.data, self.module_names)

    return (
        InstallModuleSchedulerPlugin(zip_filename, data, module_names),
        InstallModuleWorkerPlugin(zip_filename, data, module_names),
    )


def upload_this_module(dask_client: DaskClient):
    """
    Upload this current module from the caller environment to the dask scheduler and workers.

    The zip is installed by a scheduler plugin and a worker plugin named after the zip, so after a hash of its
    content, and registered as idempotent: when several jobs run on the same cluster with the same version of this
    module, only the first one installs it, the others don't touch the dask cluster. The worker plugin is also run
    by the dask workers added later to the cluster. The plugins of the other versions of this module are
    unregistered first.

    WARNING: These modules should not import other modules that are not installed in the dask
    environment or you'll have import errors.

    Args:
        dask_client: dask client to which upload the modules.
    """
    zip_filename, data = build_module_zip()
    plugin_name = zip_filename.removesuffix(".zip")
    _unregister_stale_plugins(dask_client, plugin_name)
    scheduler_plugin, worker_plugin = make_module_install_plugins(
        zip_filename,
        data,
        _uploaded_module_names(Path(__file__).parent.parent.name),
    )
    logger.debug(f"Install {zip_filename!r} on the dask scheduler and workers")
    # Install on the scheduler first: it must be able to unpickle the task graphs sent to the workers
    dask_client.register_plugin(scheduler_plugin, name=plugin_name)
    dask_client.register_plugin(worker_plugin, name=plugin_name)


def _unregister_stale_plugins(dask_client: DaskClient, plugin_name: str):
    """
    Unregister the plugins that installed other versions of this module on the dask scheduler and workers.

    The scheduler replays all its worker plugins on each new or restarted worker. Without this cleanup, a long
    running cluster would keep:
      - the UploadFile plugins registered by client.upload_file() (one per job, named
        "<tmpdir>/rs_dpr_service.zip<uuid>") by the previous versions: replayed concurrently, they all write the
        same rs_dpr_service.zip on the new worker and fail with "EOFError: EOF read where not expected";
      - the plugins of the previous versions of this module, each one writing a zip on each new worker.

    client.upload_file() also registered a scheduler plugin with the same name, unregistered too.

    Unregistering a plugin doesn't touch the zips already written, so the running tasks of a previous version are
    not disturbed.

    Args:
        dask_client: dask client connected to the cluster
        plugin_name: name of the plugins of the current version, kept
    """
    package_name = plugin_name.rsplit("-", maxsplit=1)[0]  # "rs_dpr_service"
    legacy_name = re.compile(rf"(.*/)?{re.escape(package_name)}\.zip[0-9a-f-]{{36}}")
    previous_name = re.compile(rf"{re.escape(package_name)}-[0-9a-f]{{16}}")

    def is_stale(name: str) -> bool:
        return name != plugin_name and bool(legacy_name.fullmatch(name) or previous_name.fullmatch(name))

    def plugin_names(dask_scheduler) -> tuple[list[str], list[str]]:
        """
        Return the names of the scheduler and worker plugins (run on the scheduler).

        Local function, so cloudpickle sends it by value: the scheduler may not have this module yet.
        """
        return list(dask_scheduler.plugins), list(dask_scheduler.worker_plugins)

    scheduler_names, worker_names = dask_client.run_on_scheduler(plugin_names)
    for kind, names, unregister in (
        ("scheduler", scheduler_names, dask_client.unregister_scheduler_plugin),
        ("worker", worker_names, dask_client.unregister_worker_plugin),
    ):
        for name in filter(is_stale, names):
            logger.debug(f"Unregister the stale {kind} plugin {name!r}")
            try:
                unregister(name)
            except ValueError:
                # Already unregistered by another job connected to the same cluster
                pass


@dataclass
class ClusterInfo:
    """
    Information to connect to a DPR Dask cluster.

    Attributes:
        jupyter_token: JupyterHub API token. Only used in cluster mode, not local mode.
        dask_gateway_address: Dask gateway address, defined in Jupyter, with a different value for each organization.
        cluster_label: Dask cluster label e.g. "dask-l0"
        cluster_instance: Dask cluster instance ID (something like "dask-gateway.17e196069443463495547eb97f532834").
        If instance is empty, the DPR processor will use the first cluster with the given label.
    """

    jupyter_token: str
    dask_gateway_address: str
    cluster_label: str
    cluster_instance: str | None = ""


@contextmanager
def conversion_sigterm(proc: subprocess.Popen):
    """Forward Kubernetes cancellation to the conversion subprocess."""
    previous = signal.signal(signal.SIGTERM, lambda _signum, _frame: proc.terminate())
    try:
        yield
    finally:
        signal.signal(signal.SIGTERM, previous)


def convert_safe_to_zarr(
    cfg: dict,
    s3_env: dict[str, str] | None = None,
    job_id: str = "",
    *,
    handle_sigterm: bool = False,
):
    """
    Convert from legacy product (safe format) into Zarr format using EOPF in a subprocess.

    This runs the rs_dpr_service.safe_to_zarr module as a subprocess, passing config as JSON string.
    Its output is forwarded live to the job log stream.

    Args:
        cfg: conversion configuration
        s3_env: S3 bucket credentials env vars (see S3_ENV_VARS) from the calling service, passed to the
            subprocess because they are not set in the dask worker environment.
        job_id: job id, to forward the subprocess output to the job log stream
        handle_sigterm: forward Job termination to the child process (main thread only)
    """

    # Serialize the config
    cfg_str = json.dumps(cfg)

    # Jobs use installed sources; uploaded ZIPs remain supported for existing callers.
    module_path = Path(__file__).resolve()
    zip_path = Path(str(module_path).split(".zip", maxsplit=1)[0] + ".zip")
    if module_path.is_file():
        python_path = module_path.parents[2]
    elif zip_path.is_file():
        python_path = zip_path
    else:
        raise RuntimeError(f"Cannot locate rs_dpr_service.zip at {zip_path}")

    # Make the same packaged conversion code importable in the subprocess.
    env = os.environ.copy()
    env.update(s3_env or {})
    env["PYTHONPATH"] = str(python_path) + os.pathsep + env.get("PYTHONPATH", "")
    ignore_eopf_warnings(env)
    # Load a single chunk at a time in the subprocess dask threaded scheduler, to bound its memory
    env.setdefault("DASK_NUM_WORKERS", CONVERSION_DASK_NUM_WORKERS)

    # The SAFE is staged in the temporary directory
    log_worker_resources(job_id, tempfile.gettempdir(), role="Conversion runner")

    # The subprocess writes its result into this pipe, its output contains the logs.
    # NOTE: the result is read once the subprocess has finished: it must be smaller than the pipe buffer (64 KiB).
    result_read, result_write = os.pipe()
    with os.fdopen(result_read, encoding="utf-8") as result_file:
        try:
            # Run the converter as a module
            cmd = [sys.executable, "-m", "rs_dpr_service.safe_to_zarr", cfg_str, str(result_write)]
            logger.info(f"[JOB:{job_id}] Start the SAFE to Zarr conversion of {cfg.get('safe_uri')!r}")
            with subprocess.Popen(
                cmd,
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                text=True,
                env=env,
                pass_fds=(result_write,),
            ) as proc:
                # Close our copy of the write end, so the read returns at the subprocess exit
                os.close(result_write)
                result_write = -1
                with conversion_sigterm(proc) if handle_sigterm else nullcontext():
                    tail = forward_subprocess_output(proc, job_id)
                    returncode = proc.wait()
        finally:
            if result_write >= 0:
                os.close(result_write)

        if returncode != 0:
            raise RuntimeError(f"Conversion failed: {describe_exit_code(returncode)}.{format_output_tail(tail)}")
        result = result_file.read().strip()
    if not result:
        raise RuntimeError(f"Conversion failed: no result written.{format_output_tail(tail)}")
    return result


class TaskTableCaller:
    """Load a processor tasktable on a Dask worker."""

    def __init__(
        self,
        caller_env: dict[str, str],
        span_context: SpanContext,
        job_id: str,
    ):
        """Capture the service environment and trace context for the worker."""
        self.caller_env: dict[str, str] = caller_env
        self.span_context = span_context
        self.job_id: str = job_id

    def copy_caller_env(self):
        """
        Copy environment variables from the calling service environment to the dask client.
        This function is run from inside the dask pod.
        """
        # Copy env vars from the caller
        keys = [
            "RSPY_LOCAL_MODE",
            "S3_ACCESSKEY",
            "S3_SECRETKEY",
            "S3_ENDPOINT",
            "S3_REGION",
            # Opentelemetry
            "OTEL_SERVICE_NAME",
            "TEMPO_ENDPOINT",
            "TRACEPARENT",
            "TRACESTATE",
        ]

        # Copy our environment variables
        copy_environment(self.caller_env, keys)

        # Reload this module to read updated env vars (local/cluster mode)
        reload(settings)

        # Init AWS env
        set_aws_env()

    def get_tasktable(
        self,
        module_name: str,
        class_name: str,
    ):
        """
        Return the DPR tasktable. This function is run from inside the dask pod.
        """
        # Copy env vars from the caller
        self.copy_caller_env()

        # Init opentelemetry and record all task in an Opentelemetry span
        init_traces()
        with start_span(__name__, f"dpr_dask_tasktable_{class_name}", self.span_context):
            # Load the python class
            class_ = getattr(importlib.import_module(module_name), class_name)

            # Get the tasktable for default mode. See:
            # https://cpm.pages.eopf.copernicus.eu/eopf-cpm/main/processor-orchestration-guide/tasktables.html#tasktables
            logger.debug(f"[JOB:{self.job_id}] Available modes for {class_}: {class_.get_available_modes()}")
            default_mode = class_.get_default_mode()
            tasktable = class_.get_tasktable_description(default_mode)
            return tasktable

    # pylint: disable=import-outside-toplevel

    # Get logging configuration file
    # log_conf_file = self.payload_contents.get("logging")

    # Patch the log config to set "disable_existing_loggers" to False else the logs are disabled.
    # This is a workaround for https://gitlab.eopf.copernicus.eu/cpm/eopf-cpm/-/issues/837
    # if log_conf_file:
    #     log_conf_file = osp.join(payload_dir, log_conf_file)
    #     logger.warning("Patching logging configuration to use"
    # "'disable_existing_loggers=False': {log_conf_file!r}")
    #     with open(log_conf_file, encoding="utf-8") as opened:
    #         log_conf_contents = yaml.safe_load(opened)
    #         log_conf_contents["disable_existing_loggers"] = False
    #     with open(log_conf_file, "w+", encoding="utf-8") as opened:
    #         opened.write(yaml.safe_dump(log_conf_contents))
