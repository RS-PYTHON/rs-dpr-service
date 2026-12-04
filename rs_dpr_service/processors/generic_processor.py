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

from dask.distributed import (  # LocalCluster,
    Client,
)
from dask_gateway.client import GatewayServerError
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
from rs_dpr_service.utils.init_opentelemetry import record_error, start_span
from rs_dpr_service.utils.job_logger import JobLogger
from rs_dpr_service.utils.logging import Logging
from rs_dpr_service.utils.settings import LOCAL_MODE, ExperimentalConfig, env_bool

logger = Logging.default(__name__)


class GenericProcessor(BaseProcessor):
    """
    Common signature of a processor in DPR-service.

    NOTE: a new instance of this class is called for every endpoint call.
    """

    # False for the processors that do not run the EOPF runner (they override manage_dask_tasks)
    supports_kubernetes_job: bool = True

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
        """Return the EOPF tasktable for a given module and class names"""
        dask_client = self.cluster_handler.setup_dask_connection(self.job_logger.job_id)

        try:
            # Extract span infos to send to Dask
            span_context = trace.get_current_span().get_span_context()

            dpr_processor = call_dask.ProcessorCaller(
                caller_env=dict(os.environ),
                span_context=span_context,
                dask_gateway_address=self.cluster_handler.dask_gateway_address,
                cluster_info=self.cluster_handler.cluster_info,
                processor_name=self.get_processor_name(),
                job_id=self.job_logger.job_id,
                data={},  # not used for the tasktables
            )

            # Run processor in the dask client
            task_table_task = dask_client.submit(
                dpr_processor.get_tasktable,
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

        self.job_logger.log_job_execution(JobStatus.running, 0, "Processor execution started")
        # Start execution
        loop = asyncio.get_event_loop()
        if loop.is_running():
            # If the loop is running, schedule the async function
            _ = asyncio.create_task(self.start_processor(data))
        else:
            # If the loop is not running, run it until complete
            loop.run_until_complete(self.start_processor(data))

        return self.job_logger.get_execute_result()

    async def start_processor(
        self,
        data: dict,
    ) -> tuple[str, dict]:
        """
        Method used to trigger dask distributed streaming process.
        It creates dask client object, gets the external dpr_payload sources access token
        Prepares the tasks for execution
        Manage eventual runtime exceptions

        Args:
            catalog_collection (str): Name of the catalog collection.

        Returns:
            tuple: tuple of MIME type and process response (dictionary containing the job ID and a
                status message).
                Example: ("application/json", {"running": <job_id>})
        """
        debug_data = copy.deepcopy(data)
        if "jupyter_token" in debug_data:
            debug_data["jupyter_token"] = f"{data['jupyter_token'][:2]}***{data['jupyter_token'][-3:]}"
        logger.debug(f"Starting main loop for {debug_data}")

        try:
            experimental_config = ExperimentalConfig(**data.get("experimental_config", {}))

            # Nominal cluster case: run the EOPF driver in a dedicated Kubernetes Job
            if self.runs_in_kubernetes_job():
                self.job_logger.log_job_execution(JobStatus.running, 0, "Submitting the processing Kubernetes Job")
                try:
                    await asyncio.to_thread(self.manage_processing_job, data)
                except Exception:  # pylint: disable=broad-exception-caught
                    self.job_logger.log_job_execution(
                        JobStatus.failed,
                        0,
                        f"Error from the processing Job monitoring thread: {traceback.format_exc()}",
                        log_exception=True,
                    )
                return self.job_logger.get_execute_result()

            # For testing: run the eopf-cpm scheduler on local.
            # It will then init a dask LocalCluster instance itself.
            if LOCAL_MODE and experimental_config.local_cluster.enabled:
                dask_client = None

            # Nominal case: run the eopf-cpm scheduler on a dedicated cluster pod, not locally.
            # This call is blocking (connection to the dask gateway, cluster scaling, ...) so run it
            # in a thread, else the event loop is frozen (e.g. the SSE log streams and health checks).
            else:
                dask_client = await asyncio.to_thread(
                    self.cluster_handler.setup_dask_connection,
                    self.job_logger.job_id,
                )
        except KeyError as ke:
            return self.job_logger.log_job_execution(
                JobStatus.failed,
                0,
                f"Failed to start the dpr-service process: No env var {ke} found",
                log_exception=True,
            )
        except (RuntimeError, GatewayServerError):
            return self.job_logger.log_job_execution(
                JobStatus.failed,
                0,
                f"Failed to start the dpr-service process: {traceback.format_exc()}",
                log_exception=True,
            )

        self.job_logger.log_job_execution(JobStatus.running, 0, "Sending task to the dask cluster")

        # Manage dask tasks in a separate thread
        # starting a thread for managing the dask callbacks
        logger.debug("Starting tasks monitoring thread")
        try:
            await asyncio.to_thread(
                self.manage_dask_tasks,
                dask_client,
                data,
            )
        except Exception:  # pylint: disable=broad-exception-caught
            self.job_logger.log_job_execution(
                JobStatus.failed,
                0,
                f"Error from tasks monitoring thread: {traceback.format_exc()}",
                log_exception=True,
            )

        # cleanup by disconnecting the dask client
        if dask_client:
            await asyncio.to_thread(dask_client.close)

        return self.job_logger.get_execute_result()

    @classmethod
    def runs_in_kubernetes_job(cls) -> bool:
        """
        Return True to run the EOPF driver in a Kubernetes Job, False to submit it as a Dask task.

        The Dask task can be restored with DPR_PROCESSING_IN_KUBERNETES_JOB=false.
        """
        if not cls.supports_kubernetes_job:
            return False
        return env_bool("DPR_PROCESSING_IN_KUBERNETES_JOB", default=True)

    def manage_processing_job(self, data: dict):
        """Run the processing in a Kubernetes Job and wait for its end."""
        job_id = self.job_logger.job_id
        processor_name = self.get_processor_name()
        with start_span(__name__, f"dpr_processing_job_{processor_name}") as span:
            try:
                # Fills cluster_info.cluster_instance if only the label is given
                report = self.cluster_handler.resolve_cluster()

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
                launcher = ProcessingJobLauncher()
                credentials = (
                    {
                        "LOCAL_DASK_USERNAME": os.environ["LOCAL_DASK_USERNAME"],
                        "LOCAL_DASK_PASSWORD": os.environ["LOCAL_DASK_PASSWORD"],
                    }
                    if LOCAL_MODE
                    else {"JUPYTERHUB_API_TOKEN": self.cluster_handler.cluster_info.jupyter_token}
                )
                name = launcher.submit(
                    job_id,
                    processor_name,
                    image,
                    env,
                    credentials,
                )
                self.job_logger.log_job_execution(JobStatus.running, 50, f"Kubernetes Job {name!r} running")
                launcher.wait(name, job_id)

            except ProcessingJobError as e:
                self._handle_error(span, e, str(e))
                return
            except Exception as e:  # pylint: disable=broad-exception-caught
                self._handle_error(span, e, f"Processing Job failed: {traceback.format_exc()}")
                return

        # The runner returns no result for now, as the Dask task did
        self.job_logger.log_job_execution(JobStatus.successful, 100, str({}))

    def manage_dask_tasks(self, dask_client: Client | None, data: dict):
        """
        Manages Dask tasks where the dpr processor is started.
        """
        if dask_client:
            logger.info(f"Processing tasks monitoring started with dask client {dask_client}")
        res = None

        self.job_logger.log_job_execution(
            JobStatus.running,
            50,
            "In progress",
        )
        processor_name = self.get_processor_name()
        with start_span(__name__, f"dpr_manage_dask_tasks_{processor_name}") as span:
            try:
                # Build the processor caller with span context
                dpr_processor = call_dask.ProcessorCaller(
                    caller_env=dict(os.environ),
                    span_context=span.get_span_context(),
                    dask_gateway_address=self.cluster_handler.dask_gateway_address,
                    cluster_info=self.cluster_handler.cluster_info,
                    processor_name=processor_name,
                    job_id=self.job_logger.job_id,
                    data=data,
                )

                # Nominal usecase: run processor in the dask client
                if dask_client:
                    dpr_task = dask_client.submit(
                        dpr_processor.run_processor,
                        pure=False,  # disable cache
                    )

                # Specific case for local debugging
                else:
                    dpr_task = None
                    res = dpr_processor.run_processor()

            except Exception as e:  # pylint: disable=broad-exception-caught
                if not dask_client:
                    logger.exception(traceback.format_exc())
                    raise
                self._handle_error(span, e, f"Submitting task to dask cluster failed: {traceback.format_exc()}")
                return

            try:
                if dpr_task:
                    res = dpr_task.result()  # This will raise the exception from the task if it failed
                    logger.info("%s Task streaming completed", dpr_task.key)

            except Exception as e:  # pylint: disable=broad-exception-caught
                error_msg = f"Processing task failed: {traceback.format_exc()}"
                if diagnostic := explain_task_failure(dask_client, e):
                    error_msg += f"\n{diagnostic}"
                self._handle_error(span, e, error_msg)
                return

        # Update status and insert the result of the dask task in the jobs table
        self.job_logger.log_job_execution(JobStatus.successful, 100, str(res))

        # Update the subscribers for token refreshment
        logger.info("Tasks monitoring finished")

    def _handle_error(self, span: Span, e: Exception, error_msg: str):
        record_error(span, e)
        self.job_logger.log_job_execution(JobStatus.failed, None, error_msg, log_exception=True)
