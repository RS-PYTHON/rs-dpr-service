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

"""Tests for EOPF processor configuration and tasktable loading."""

import pytest

from rs_dpr_service.processors.eopf_processors import (
    CRIL0Processor,
    MockupProcessor,
    S1ARDProcessor,
    S1L0Processor,
    S3L0Processor,
    S3L1OLCIProcessor,
    S3L2OLCIProcessor,
)
from rs_dpr_service.processors.generic_processor import GenericProcessor

from .conftest import get_cluster_info


@pytest.mark.parametrize(
    ("processor_cls", "tasktable_module", "tasktable_class"),
    [
        # Each class hardcodes the EOPF module/class names later used by the generic Dask flow.
        (MockupProcessor, "", ""),
        (S1L0Processor, "l0.s1.s1_l0_processor", "S1L0Processor"),
        (S3L0Processor, "l0.s3.s3_l0_processor", "S3L0Processor"),
        (S1ARDProcessor, "s1_ard.computing.ard_processing_units", "Calibration"),
        (S3L1OLCIProcessor, "s3olci.s3_ol1.ol1_processor", "OL1Processor"),
        (S3L2OLCIProcessor, "s3olci.s3_ol2.ol2_processor", "OL2Processor"),
        (CRIL0Processor, "cri_l0_dp.processors.l0_processor", "L0Processor"),
    ],
)
def test_eopf_processors_initialize_expected_generic_processor_configuration(
    mocker,
    processor_cls,
    tasktable_module,
    tasktable_class,
):
    """Test each EOPF processor initializes the expected generic processor configuration."""
    # The constructors go through GenericProcessor, which immediately builds a DaskClusterHandler.
    db_process_manager = mocker.Mock()

    cluster_info = get_cluster_info()
    processor = processor_cls(db_process_manager=db_process_manager, cluster_info=cluster_info)

    assert isinstance(processor, GenericProcessor)
    assert processor.tasktable_module == tasktable_module
    assert processor.tasktable_class == tasktable_class
    assert processor.cluster_handler.cluster_info is cluster_info
    assert processor.cluster_handler.dask_gateway_address == "http://dask-gateway.test"
    db_process_manager.add_job.assert_called_once()


@pytest.mark.parametrize(
    ("processor_cls", "expected_filename"),
    [
        (MockupProcessor, "TaskTable_MOCKUP_generated_by_rs_python_v1.json"),
        (S1L0Processor, "TaskTable_S1_L0_generated_by_rs_python_v1.json"),
        (S3L0Processor, "TaskTable_S3_L0_generated_by_rs_python_v1.json"),
        (S1ARDProcessor, "TaskTable_S1_ARD_generated_by_rs_python_v1.json"),
        (S3L1OLCIProcessor, "TaskTable_S3_L1OLCI_generated_by_rs_python_v1.json"),
        (S3L2OLCIProcessor, "TaskTable_S3_L2OLCI_generated_by_rs_python_v1.json"),
        (CRIL0Processor, "TaskTable_CRI_L0_generated_by_rs_python_v1.json"),
    ],
)
@pytest.mark.asyncio
async def test_eopf_processors_get_tasktable_loads_the_expected_tasktable_file(
    mocker,
    processor_cls,
    expected_filename,
):
    """Test each EOPF processor get_tasktable() loads the expected tasktable file."""
    # Instantiation still builds the shared Dask cluster handler, even though get_tasktable() is local here.
    expected_tasktable = {"file": expected_filename}
    # Mock the loader so the test verifies which tasktable filename the processor selects.
    load_tasktable = mocker.patch(
        "rs_dpr_service.processors.eopf_processors._load_tasktable",
        return_value=expected_tasktable,
    )

    processor = processor_cls(
        db_process_manager=mocker.Mock(),
        cluster_info=get_cluster_info(),
    )

    result = await processor.get_tasktable()

    load_tasktable.assert_called_once_with(expected_filename)
    assert result == expected_tasktable


@pytest.mark.parametrize(
    ("processor_cls", "output_count"),
    [
        (S1L0Processor, 18),
        (S3L0Processor, 25),
        (S3L1OLCIProcessor, 2),
        (S3L2OLCIProcessor, 1),
    ],
)
@pytest.mark.asyncio
async def test_tasktables_use_obstore_for_outputs(mocker, processor_cls, output_count):
    """Zarr outputs use obstore unless overridden by the flow."""
    processor = processor_cls(
        db_process_manager=mocker.Mock(),
        cluster_info=get_cluster_info(),
    )

    tasktable = await processor.get_tasktable()
    outputs = {output["name"]: output for output in tasktable["io"]["output"]}

    assert len(outputs) == output_count
    for output in outputs.values():
        assert output["engine"] == "cpm_zarr"
        assert output["writer_params"]["use_obstore"] is True
