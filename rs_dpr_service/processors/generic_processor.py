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

"""S1L0 and S3L0 Processors"""

import asyncio  # for handling asynchronous tasks
import copy
import os
import traceback

from opentelemetry import trace
from opentelemetry.propagate import inject
from opentelemetry.trace.span import Span
from pygeoapi.process.base import BaseProcessor
from pygeoapi.process.manager.postgresql import (
    PostgreSQLManager,  # pylint: disable=C0302
)
from pygeoapi.util import JobStatus

from rs_dpr_service.dask import call_dask
from rs_dpr_service.dask.call_dask import ClusterInfo
from rs_dpr_service.dask.dask_cluster_handler import DaskClusterHandler
from rs_dpr_service.dask.worker_diagnostics import explain_task_failure
from rs_dpr_service.processing_job import (
    ProcessingJobError,
    ProcessingJobLauncher,
    build_runner_env,
)
from rs_dpr_service.utils.executors import run_blocking
from rs_dpr_service.utils.init_opentelemetry import record_error, start_span
from rs_dpr_service.utils.job_logger import JobLogger
from rs_dpr_service.utils.logging import Logging
from rs_dpr_service.utils.settings import LOCAL_MODE, env_bool

logger = Logging.default(__name__)
# Keep background monitors alive and track them for shutdown.
processing_tasks: set[asyncio.Task] = set()


async def stop_processing_tasks():
    """Stop local monitors before closing the service's blocking I/O pools."""
    tasks = [task for task in processing_tasks if task.get_loop() is asyncio.get_running_loop()]
    for task in tasks:
        task.cancel()
    await asyncio.gather(*tasks, return_exceptions=True)


class GenericProcessor(BaseProcessor):
    """
    Common signature of a processor in DPR-service.

    NOTE: a new instance of this class is called for every endpoint call.
    """

    def __init__(
        self,
        db_process_manager: PostgreSQLManager,
        cluster_info: ClusterInfo,
        local_mode_address: str = "",
        tasktable_module: str = "",
        tasktable_class: str = "",
    ):  # pylint: disable=super-init-not-called
        self.tasktable_module = tasktable_module
        self.tasktable_class = tasktable_class
        self.job_logger = JobLogger(db_process_manager)
        self.cluster_handler = DaskClusterHandler(cluster_info, local_mode_address)

    def get_processor_name(self):
        """Return the normalized processor name in lowercase"""
        return self.__class__.__name__.lower().replace("processor", "")

    async def get_tasktable(self):
        """Return the EOPF tasktable without holding a default-pool thread during Dask waits."""
        return await run_blocking("dask", self._get_tasktable)

    def _get_tasktable(self):
        """Retrieve the tasktable without blocking the service event loop."""
        dask_client = self.cluster_handler.setup_dask_connection(self.job_logger.job_id)

        try:
            # Extract span infos to send to Dask
            span_context = trace.get_current_span().get_span_context()

            tasktable_caller = call_dask.TaskTableCaller(
                caller_env=dict(os.environ),
                span_context=span_context,
                job_id=self.job_logger.job_id,
            )

            # Run processor in the dask client
            task_table_task = dask_client.submit(
                tasktable_caller.get_tasktable,
                module_name=self.tasktable_module,
                class_name=self.tasktable_class,
                pure=False,  # disable cache
            )
            res = task_table_task.result()
            return res
        except Exception as e:  # pylint: disable=broad-exception-caught
            error_msg = f"Submitting task to dask cluster failed. Reason: {traceback.format_exc()}"
            if diagnostic := explain_task_failure(dask_client, e):
                error_msg += f"\n{diagnostic}"
            logger.exception(error_msg)
            raise e
        finally:
            # cleanup by disconnecting the dask client
            dask_client.close()

    # Override from BaseProcessor, execute is async in RSPYProcessor
    async def execute(  # pylint: disable=invalid-overridden-method
        self,
        data: dict,
        _outputs=None,
    ) -> tuple[str, dict]:
        """
        Asynchronously execute the dpr process in the dask cluster
        """
        # Set experimental configuration from env var
        if env_bool("DPR_LOCAL_CLUSTER", default=False):
            data.setdefault("experimental_config", {})
            data["experimental_config"].setdefault("local_cluster", {})
            data["experimental_config"]["local_cluster"]["enabled"] = True
        debug_data = copy.deepcopy(data)
        if "jupyter_token" in debug_data:
            debug_data["jupyter_token"] = f"{data['jupyter_token'][:2]}***{data['jupyter_token'][-3:]}"
        logger.debug(f"Executing processor for {debug_data}")

        await asyncio.to_thread(self.job_logger.log_job_execution, JobStatus.running, 0, "Processor execution started")
        task = asyncio.create_task(self.start_processor(data))
        processing_tasks.add(task)
        task.add_done_callback(processing_tasks.discard)

        return self.job_logger.get_execute_result()

    async def start_processor(
        self,
        data: dict,
    ) -> tuple[str, dict]:
        """
        Submit and monitor the Kubernetes Job without blocking the event loop.

        Returns:
            tuple: tuple of MIME type and process response (dictionary containing the job ID and a
                status message).
                Example: ("application/json", {"running": <job_id>})
        """
        debug_data = copy.deepcopy(data)
        if "jupyter_token" in debug_data:
            debug_data["jupyter_token"] = f"{data['jupyter_token'][:2]}***{data['jupyter_token'][-3:]}"
        logger.debug(f"Starting main loop for {debug_data}")

        await asyncio.to_thread(
            self.job_logger.log_job_execution,
            JobStatus.running,
            0,
            "Submitting the processing Kubernetes Job",
        )
        try:
            await self.manage_processing_job(data)
        except Exception:  # pylint: disable=broad-exception-caught
            await asyncio.to_thread(
                self.job_logger.log_job_execution,
                JobStatus.failed,
                0,
                f"Error from the processing Job monitoring: {traceback.format_exc()}",
                log_exception=True,
            )

        return self.job_logger.get_execute_result()

    async def manage_processing_job(self, data: dict):
        """Run the processing in a Kubernetes Job and wait for its end."""
        job_id = self.job_logger.job_id
        processor_name = self.get_processor_name()
        with start_span(__name__, f"dpr_processing_job_{processor_name}") as span:
            try:
                # Fills cluster_info.cluster_instance if only the label is given
                report = await run_blocking("dask", self.cluster_handler.resolve_cluster)

                # Run the driver with the image of the Dask workers, so they have the same package versions
                image = (report.options or {}).get("image")
                if not image:
                    raise ProcessingJobError(
                        f"No image found in the options of Dask cluster {report.name!r}",
                    )

                carrier: dict[str, str] = {}
                inject(carrier)
                env = build_runner_env(
                    job_id=job_id,
                    processor_name=processor_name,
                    data=data,
                    cluster_info=self.cluster_handler.cluster_info,
                    dask_gateway_address=self.cluster_handler.dask_gateway_address,
                    trace_carrier=carrier,
                )
                launcher = await run_blocking("kubernetes", ProcessingJobLauncher)
                credentials = {}
                if processor_name != "conversion":
                    credentials = (
                        {
                            "LOCAL_DASK_USERNAME": os.environ["LOCAL_DASK_USERNAME"],
                            "LOCAL_DASK_PASSWORD": os.environ["LOCAL_DASK_PASSWORD"],
                        }
                        if LOCAL_MODE
                        else {"JUPYTERHUB_API_TOKEN": self.cluster_handler.cluster_info.jupyter_token}
                    )
                name = await run_blocking(
                    "kubernetes",
                    launcher.submit,
                    job_id,
                    processor_name,
                    image,
                    env,
                    credentials,
                )
                await asyncio.to_thread(
                    self.job_logger.log_job_execution,
                    JobStatus.running,
                    50,
                    f"Kubernetes Job {name!r} created; waiting for pod",
                )
                result = await launcher.wait(name, job_id, conversion=processor_name == "conversion")

            except ProcessingJobError as e:
                await asyncio.to_thread(self._handle_error, span, e, str(e))
                return
            except Exception as e:  # pylint: disable=broad-exception-caught
                await asyncio.to_thread(self._handle_error, span, e, f"Processing Job failed: {traceback.format_exc()}")
                return

        await asyncio.to_thread(self.job_logger.log_job_execution, JobStatus.successful, 100, result)

    def _handle_error(self, span: Span, e: Exception, error_msg: str):
        record_error(span, e)
        self.job_logger.log_job_execution(JobStatus.failed, None, error_msg, log_exception=True)
