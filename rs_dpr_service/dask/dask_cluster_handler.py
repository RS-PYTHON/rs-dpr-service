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

"""Module to handle connection to Dask cluster."""

import logging
import os
from collections.abc import Callable

from dask.distributed import (  # LocalCluster,
    Client,
)
from dask_gateway import Gateway, GatewayCluster
from dask_gateway.auth import BasicAuth, JupyterHubAuth
from dask_gateway.client import ClusterReport
from distributed.client import TOPIC_PREFIX_FORWARDED_LOG_RECORD
from opentelemetry.trace import StatusCode

from rs_dpr_service.dask import call_dask
from rs_dpr_service.dask.call_dask import ClusterInfo
from rs_dpr_service.utils.init_opentelemetry import record_error, start_span
from rs_dpr_service.utils.logging import Logging
from rs_dpr_service.utils.settings import LOCAL_MODE, set_dask_env

logger = Logging.default(__name__)

# Topic of the dask worker log records forwarded by Client.forward_logging() for the root logger
FORWARDED_LOGS_TOPIC = f"{TOPIC_PREFIX_FORWARDED_LOG_RECORD}-forward-logging-<root>"


def make_forwarded_log_handler(job_id: str) -> Callable[[tuple[float, dict]], None]:
    """
    Return the handler of the dask worker log records forwarded to the dask client of a job.

    All the dask clients connected to a cluster receive the log records of all the workers, so with N jobs running
    at the same time in this rs-dpr-service instance, each "[JOB:<id>]" record would be handled N times and appear N
    times in the job log stream. Each client only handles the records of its own job, and the records of no job.

    Args:
        job_id: job id of the dask client
    """
    job_tag = f"[JOB:{job_id}]"

    def handle(event: tuple[float, dict]):
        _, record_attrs = event
        # The worker sends the formatted message in "msg"
        message = str(record_attrs.get("msg", ""))
        if "[JOB:" in message and job_tag not in message:
            return
        record = logging.makeLogRecord(record_attrs)
        logging.getLogger(record.name).handle(record)

    return handle


class DaskClusterHandler:  # pylint: disable=too-few-public-methods
    """
    Class to handle connection to Dask cluster.

    NOTE: a new instance of this class is called for every endpoint call.
    """

    def __init__(self, cluster_info: ClusterInfo, local_mode_address: str):
        self.cluster_info = cluster_info
        self.dask_gateway_address = os.environ[local_mode_address] if LOCAL_MODE else cluster_info.dask_gateway_address
        self.cluster: GatewayCluster

    def resolve_cluster(self) -> ClusterReport:
        """
        Find the target cluster on the Dask Gateway, without creating a Dask client.

        Fills cluster_info.cluster_instance when only the cluster label was given.

        Returns:
            The Gateway report of the cluster, which contains its options (e.g. the worker image).
        """
        gateway, report = self._find_cluster()
        gateway.close()
        return report

    def _connect_to_cluster(self):
        """
        Handles the first part of setup_dask_connection.
        See there for details.
        """
        gateway, _ = self._find_cluster()
        self.cluster = gateway.connect(self.cluster_info.cluster_instance)
        if not self.cluster:
            logger.exception("Failed to create the cluster")
            raise RuntimeError("Failed to create the cluster")
        logger.info(f"Successfully connected to the {self.cluster_info.cluster_label!r} dask cluster")

    def _find_cluster(self) -> tuple[Gateway, ClusterReport]:
        """Connect to the gateway and return the report of the target cluster."""
        cluster_label = self.cluster_info.cluster_label

        # Connect to the gateway and get the list of the clusters
        try:
            # In local mode, authenticate to the dask cluster with username/password
            if LOCAL_MODE:
                gateway_auth = BasicAuth(
                    os.environ["LOCAL_DASK_USERNAME"],
                    os.environ["LOCAL_DASK_PASSWORD"],
                )

            # Cluster mode
            else:
                # check the auth type, only jupyterhub type supported for now
                auth_type = os.environ["DASK_GATEWAY__AUTH__TYPE"]
                # Handle JupyterHub authentication
                if auth_type == "jupyterhub":
                    gateway_auth = JupyterHubAuth(api_token=self.cluster_info.jupyter_token)
                else:
                    logger.error(f"Unsupported authentication type: {auth_type}")
                    raise RuntimeError(f"Unsupported authentication type: {auth_type}")

            gateway = Gateway(
                address=self.dask_gateway_address,
                auth=gateway_auth,
            )

            # Sort the clusters by newest first
            clusters = sorted(gateway.list_clusters(), key=lambda cluster: cluster.start_time, reverse=True)
            logger.debug(f"Cluster list for gateway {self.dask_gateway_address!r}: {clusters}")

            # We need to find the cluster instance, if it is not set in the input info
            if not self.cluster_info.cluster_instance:

                # Look up the cluster by its configured cluster_name label.
                logger.info(f"Cluster label: {cluster_label}")
                cluster_labels = [
                    cluster.options.get("cluster_name") for cluster in clusters if isinstance(cluster.options, dict)
                ]
                logger.info(f"Available cluster labels: {cluster_labels}")

                # Keep the newest matching cluster, as the list is already sorted.
                self.cluster_info.cluster_instance = next(
                    (
                        cluster.name
                        for cluster in clusters
                        if isinstance(cluster.options, dict) and cluster.options.get("cluster_name") == cluster_label
                    ),
                    "",
                )
                logger.info(f"Cluster instance: {self.cluster_info.cluster_instance}")

                if not self.cluster_info.cluster_instance:
                    raise IndexError(f"Dask cluster with 'cluster_name'={cluster_label!r} was not found.")

            report = next((cluster for cluster in clusters if cluster.name == self.cluster_info.cluster_instance), None)
            if report is None:
                raise IndexError(f"Dask cluster instance {self.cluster_info.cluster_instance!r} was not found.")
            return gateway, report

        except KeyError as e:
            logger.exception(
                "Failed to retrieve the required connection details for "
                "the Dask Gateway from one or more of the following environment variables: "
                "DASK_GATEWAY_ADDRESS, RSPY_DASK_DPR_SERVICE_CLUSTER_NAME, "
                f"DASK_GATEWAY__AUTH__TYPE. {e}",
            )

            raise RuntimeError(
                f"Failed to retrieve the required connection details for Dask Gateway. Missing key:{e}",
            ) from e
        except IndexError as e:
            logger.exception(f"Failed to find the specified dask cluster: {e}")
            raise RuntimeError(f"No dask cluster named {cluster_label!r} was found.") from e

    def setup_dask_connection(self, job_id: str | None = None) -> Client:
        """Connects a dask cluster scheduler
        Establishes a connection to a Dask cluster, either in a local environment or via a Dask Gateway in
        a Kubernetes cluster. This method checks if the cluster is already created (for local mode) or connects
        to a Dask Gateway to find or create a cluster scheduler (for Kubernetes mode, see RSPY_LOCAL_MODE env var).

        1. **Local Mode**:
        - If `self.cluster` already exists, it assumes the Dask cluster was created when the application started,
            and proceeds without creating a new cluster.

        2. **Kubernetes Mode**:
        - If `self.cluster` is not already defined, the method attempts to connect to a Dask Gateway
            (using environment variables `DASK_GATEWAY_ADDRESS` and `DASK_GATEWAY__AUTH__TYPE`) to
            retrieve a list of existing clusters.
        - If no clusters are available, it attempts to create a new cluster scheduler.

        Args:
            job_id: id of the job using this client, to only handle the forwarded log records of this job

        Raises:
            RuntimeError: Raised if the cluster name is None, required environment variables are missing,
                        cluster creation fails or authentication errors occur.
            KeyError: Raised if the necessary Dask Gateway environment variables (`DASK_GATEWAY_ADDRESS`,
                `DASK_GATEWAY__AUTH__TYPE`, `RSPY_DASK_DPR_SERVICE_CLUSTER_NAME` ) are not set.
            IndexError: Raised if no clusters are found in the Dask Gateway and new cluster creation is attempted.
            dask_gateway.exceptions.GatewayServerError: Raised when there is a server-side error in Dask Gateway.
            dask_gateway.exceptions.AuthenticationError: Raised if authentication to the Dask Gateway fails.
            dask_gateway.exceptions.ClusterLimitExceeded: Raised if the limit on the number of clusters is exceeded.

        Behavior:
        1. **Cluster Creation and Connection**:
            - In Kubernetes mode, the method tries to connect to an existing cluster or creates
            a new one if none exists.
            - Error handling includes catching issues like missing environment variables, authentication failures,
            cluster creation timeouts, or exceeding cluster limits.

        2. **Logging**:
            - Logs the list of available clusters if connected via the Dask Gateway.
            - Logs the success of the connection or any errors encountered during the process.
            - Logs the Dask dashboard URL and the number of active workers.

        3. **Client Initialization**:
            - Once connected to the Dask cluster, the method creates a Dask `Client` object for managing tasks
            and logs the number of running workers.
            - If no workers are found, it scales the cluster to 1 worker.

        4. **Error Handling**:
            - Handles various exceptions during the connection and creation process, including:
            - Missing environment variables.
            - Failures during cluster creation.
            - Issues related to cluster scaling, worker retrieval, or client creation.
            - If an error occurs, the method logs the error and attempts to gracefully handle failure.

        Returns:
            Dask client
        """
        with start_span(__name__, "setup_dask_connection") as span:
            try:
                self._connect_to_cluster()

                logger.debug("Cluster dashboard: %s", self.cluster.dashboard_link)
                # create the client as well
                client = Client(self.cluster)

                # Forward logging from dask workers to the caller.
                # Only handle the records of this job, see make_forwarded_log_handler.
                client.forward_logging()
                if job_id:
                    client.subscribe_topic(FORWARDED_LOGS_TOPIC, make_forwarded_log_handler(job_id))

                # Upload local module to the dask client.
                call_dask.upload_this_module(client)

                # set_dask_env function is in utils, uploaded to the dask cluster in call_dask
                client.run(set_dask_env, os.environ)

                # This is a temporary fix for the dask cluster settings which does not create a scheduler by default
                # This code should be removed as soon as this is fixed in the kubernetes cluster
                try:
                    logger.debug(f"{client.get_versions(check=True)}")
                    workers = client.scheduler_info()["workers"]
                    logger.info(f"Number of running workers: {len(workers)}")

                except Exception as e:  # pylint: disable=broad-exception-caught
                    record_error(span, e)
                    logger.exception(f"Dask cluster client failed: {e}")
                    raise RuntimeError(f"Dask cluster client failed: {e}") from e
                if len(workers) == 0:
                    logger.info("No workers are currently running in the Dask cluster. Scaling up to 1.")
                    self.cluster.scale(1)

                # Check the cluster dashboard
                logger.debug(f"Dask Client: {client} | Cluster dashboard: {self.cluster.dashboard_link}")
                span.set_status(StatusCode.OK, str(client))

                return client
            except Exception as e:
                record_error(span, e)
                raise
