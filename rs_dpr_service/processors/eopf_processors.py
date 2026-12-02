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
Implementation of EOPF processors based on GenericProcessor.
Processors: S1L0, S3L0, S1ARD, S3OLCI.
"""

import asyncio
import json
from pathlib import Path

from pygeoapi.process.manager.postgresql import PostgreSQLManager

from rs_dpr_service.dask.call_dask import ClusterInfo
from rs_dpr_service.processors.generic_processor import GenericProcessor

CONFIG_DIR = Path(__file__).parent.parent.parent / "config"


def _read_tasktable(filename: str) -> dict:
    with open(CONFIG_DIR / filename, encoding="utf-8") as f:
        return json.load(f)


async def _load_tasktable(filename: str) -> dict:
    """Read the tasktable file in a thread to not block the event loop."""
    return await asyncio.to_thread(_read_tasktable, filename)


class MockupProcessor(GenericProcessor):
    """Mockup Processor implementation"""

    def __init__(self, db_process_manager: PostgreSQLManager, cluster_info: ClusterInfo):
        """
        Initialize MockupProcessor
        """
        super().__init__(
            db_process_manager=db_process_manager,
            cluster_info=cluster_info,
            local_mode_address="DASK_GATEWAY_EOPF_MOCKUP_ADDRESS",
        )

    async def get_tasktable(self):
        """Return the EOPF tasktable"""
        return await _load_tasktable("TaskTable_MOCKUP_generated_by_rs_python_v1.json")


class S1L0Processor(GenericProcessor):
    """S1L0 Processor implementation"""

    def __init__(self, db_process_manager: PostgreSQLManager, cluster_info: ClusterInfo):
        """
        Initialize S1L0Processor
        """
        super().__init__(
            db_process_manager=db_process_manager,
            cluster_info=cluster_info,
            local_mode_address="DASK_GATEWAY_L0_ADDRESS",
            tasktable_module="l0.s1.s1_l0_processor",
            tasktable_class="S1L0Processor",
        )

    async def get_tasktable(self):
        """Return the EOPF tasktable"""
        return await _load_tasktable("TaskTable_S1_L0_generated_by_rs_python_v1.json")


class S3L0Processor(GenericProcessor):
    """S3L0 Processor implementation"""

    def __init__(self, db_process_manager: PostgreSQLManager, cluster_info: ClusterInfo):
        """
        Initialize S3L0Processor
        """
        super().__init__(
            db_process_manager=db_process_manager,
            cluster_info=cluster_info,
            local_mode_address="DASK_GATEWAY_L0_ADDRESS",
            tasktable_module="l0.s3.s3_l0_processor",
            tasktable_class="S3L0Processor",
        )

    async def get_tasktable(self):
        """Return the EOPF tasktable"""
        return await _load_tasktable("TaskTable_S3_L0_generated_by_rs_python_v1.json")


class S1ARDProcessor(GenericProcessor):
    """S1ARD Processor implementation"""

    def __init__(self, db_process_manager: PostgreSQLManager, cluster_info: ClusterInfo):
        """
        Initialize S1ARDProcessor
        """
        super().__init__(
            db_process_manager=db_process_manager,
            cluster_info=cluster_info,
            local_mode_address="DASK_GATEWAY_S1ARD_ADDRESS",
            tasktable_module="s1_ard.computing.ard_processing_units",
            # NOTE: not implemented for now... and maybe we should be able to return the
            # tasktable for each different processing: Calibration, ReferenceDEM, ReferenceGeometry, ...
            tasktable_class="Calibration",
        )

    async def get_tasktable(self):
        """Return the EOPF tasktable"""
        return await _load_tasktable("TaskTable_S1_ARD_generated_by_rs_python_v1.json")


class S3L1OLCIProcessor(GenericProcessor):
    """S3 L1 OLCI Processor implementation"""

    def __init__(self, db_process_manager: PostgreSQLManager, cluster_info: ClusterInfo):
        """
        Initialize S3 L1 OLCI Processor
        """
        super().__init__(
            db_process_manager=db_process_manager,
            cluster_info=cluster_info,
            local_mode_address="DASK_GATEWAY_S3OLCI_ADDRESS",
            tasktable_module="s3olci.s3_ol1.ol1_processor",
            tasktable_class="OL1Processor",
        )

    async def get_tasktable(self):
        """Return the EOPF tasktable"""
        return await _load_tasktable("TaskTable_S3_L1OLCI_generated_by_rs_python_v1.json")


class S3L2OLCIProcessor(GenericProcessor):
    """S3 L2 OLCI Processor implementation"""

    def __init__(self, db_process_manager: PostgreSQLManager, cluster_info: ClusterInfo):
        """
        Initialize S3 L2 OLCI Processor
        """
        super().__init__(
            db_process_manager=db_process_manager,
            cluster_info=cluster_info,
            local_mode_address="DASK_GATEWAY_S3OLCI_ADDRESS",
            tasktable_module="s3olci.s3_ol2.ol2_processor",
            tasktable_class="OL2Processor",
        )

    async def get_tasktable(self):
        """Return the EOPF tasktable"""
        return await _load_tasktable("TaskTable_S3_L2OLCI_generated_by_rs_python_v1.json")


class CRIL0Processor(GenericProcessor):
    """CRISTAL L0 Processor implementation"""

    def __init__(self, db_process_manager: PostgreSQLManager, cluster_info: ClusterInfo):
        """
        Initialize CRIL0Processor
        """
        super().__init__(
            db_process_manager=db_process_manager,
            cluster_info=cluster_info,
            local_mode_address="DASK_GATEWAY_CRIL0_ADDRESS",
            tasktable_module="cri_l0_dp.processors.l0_processor",
            tasktable_class="L0Processor",
        )

    async def get_tasktable(self):
        """Return the EOPF tasktable"""
        return await _load_tasktable("TaskTable_CRI_L0_generated_by_rs_python_v1.json")
