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
"""Tests of the storage access check of the DPR payloads, run on the dask worker"""

import os
from unittest.mock import Mock

import pytest
import s3fs
from botocore.exceptions import ClientError
from s3fs.errors import translate_boto_error

from rs_dpr_service.dask import storage_access_check
from rs_dpr_service.dask.storage_access_check import check_storage_access

STORAGE_OPTIONS = {
    "key": "key",
    "secret": "secret",  # nosec B105 # fake credentials of the tests
    "client_kwargs": {"endpoint_url": "https://endpoint", "region_name": "region"},
}
OTHER_STORAGE_OPTIONS = {**STORAGE_OPTIONS, "key": "other"}


@pytest.fixture(name="s3")
def s3_fixture(mocker):
    """
    Mock the s3fs file systems: all the objects exist and can be read and written. Each S3 call is dispatched to the
    mock method of the same name, the storage options of the file systems are saved in s3.storage_options.
    """
    s3 = Mock()
    s3.list_objects_v2.return_value = {"Contents": [{"Key": "first/object"}]}
    s3.head_object.return_value = {}
    s3.create_multipart_upload.return_value = {"UploadId": "upload-id"}
    s3.storage_options = []

    def file_system(**storage_options):
        s3.storage_options.append(storage_options)
        return Mock(call_s3=lambda method, **kwargs: getattr(s3, method)(**kwargs))

    mocker.patch.object(s3fs, "S3FileSystem", side_effect=file_system)
    return s3


def _payload(inputs=(), adfs=(), outputs=(), storage_options=None) -> dict:
    def entries(products, params_key):
        params = {params_key: {"storage_options": storage_options}} if storage_options else {}
        return [{"id": pid, "path": path, **params} for pid, path in products]

    return {
        "workflow": [],
        "io": {
            "input_products": entries(inputs, "reader_params"),
            "adfs": entries(adfs, "adf_params"),
            "output_products": entries(outputs, "writer_params"),
        },
    }


def _s3_error(code: str) -> OSError:
    """Return the error raised by s3fs for an S3 error code"""
    return translate_boto_error(ClientError({"Error": {"Code": code, "Message": code}}, "operation"))


def _problems(payload: dict, all_storage_options=()) -> list[str]:
    with pytest.raises(RuntimeError) as error:
        check_storage_access(payload, list(all_storage_options), "job")
    assert str(error.value).splitlines()[0] == "The processor can't access its products:"
    return str(error.value).splitlines()[1:]


def test_check_storage_access_granted(s3, tmp_path, mocker):
    """
    The inputs and ADFs can be read, the outputs written, with the storage options of the payload and their env vars
    expanded, and no object is written by the check.
    """
    mocker.patch.dict(os.environ, {"REGION": "region", "IN_BUCKET": "bucket"})
    (tmp_path / "l0cfg.json").write_text("{}")
    options = {**STORAGE_OPTIONS, "client_kwargs": {"endpoint_url": "https://endpoint", "region_name": "${REGION}"}}
    payload = _payload(
        inputs=[("in", "s3://${IN_BUCKET}/owner/in/item.zarr")],
        adfs=[("adf", "s3://bucket/owner/adf/file.EOF"), ("cfg", str(tmp_path / "l0cfg.json"))],
        outputs=[("out", "s3://bucket/owner/out/uuid.zarr"), ("disk", f"file://{tmp_path}/run/disk.zarr")],
        storage_options=options,
    )
    payload["io"]["adfs"].append({"id": "dem", "path": "https://user:key@host/dem.zarr"})

    check_storage_access(payload, [options], "job")

    assert s3.storage_options == [STORAGE_OPTIONS] * 3
    s3.list_objects_v2.assert_any_call(Bucket="bucket", Prefix="owner/in/item.zarr/", MaxKeys=1)
    s3.create_multipart_upload.assert_called_once_with(Bucket="bucket", Key="owner/out/uuid.zarr/.rspy-write-check")
    s3.abort_multipart_upload.assert_called_once_with(
        Bucket="bucket",
        Key="owner/out/uuid.zarr/.rspy-write-check",
        UploadId="upload-id",
    )
    s3.put_object.assert_not_called()


def test_check_storage_access_s3fs_options_only(s3):
    """
    s3fs is only given its own storage options: the options of the other libraries used by the processor, e.g. the
    obstore retry_config of the EOPF uploads, are rejected by the aiobotocore session of s3fs.
    """
    s3fs_options = {**STORAGE_OPTIONS, "max_concurrency": 1}
    options = {**s3fs_options, "retry_config": {"max_retries": 5, "retry_timeout": 60}, "kwargs": {}}
    check_storage_access(_payload(inputs=[("in", "s3://bucket/in.zarr")], storage_options=options), [], "job")
    assert s3.storage_options == [s3fs_options]


def test_s3_file_system_real_s3fs(blockbuster):
    """
    The S3 file system of storage options with a retry_config can create its aiobotocore session, which raises
    "TypeError: AioSession.__init__() got an unexpected keyword argument 'retry_config'" with all the options.
    """
    # aiobotocore reads its configuration files in the event loop of s3fs, as on the dask workers
    blockbuster.deactivate()
    options = {**STORAGE_OPTIONS, "retry_config": {"max_retries": 5}}
    file_system = storage_access_check._s3_file_system(options)  # pylint: disable=protected-access
    file_system.connect()  # creates the aiobotocore session, without any request
    assert file_system.storage_options == STORAGE_OPTIONS


def test_check_storage_access_nothing_to_check(s3):
    """A payload without S3 or disk path is not checked."""
    check_storage_access({}, [], "job")
    check_storage_access(_payload(adfs=[("dem", "https://host/dem.zarr")]), [], "job")
    assert not s3.storage_options


def test_check_storage_access_worker_credentials(s3):
    """The products without storage options are accessed with the S3 credentials of the worker environment."""
    check_storage_access(_payload(inputs=[("in", "s3://bucket/in.zarr")]), [], "job")
    assert s3.storage_options == [{}]


def test_check_storage_access_missing(s3):
    """The missing buckets and inputs are all reported, even if other products start with the same name."""

    def list_objects_v2(**kwargs):
        if kwargs["Bucket"] == "missing-bucket":
            raise _s3_error("NoSuchBucket")
        return {}

    s3.list_objects_v2.side_effect = list_objects_v2
    s3.head_object.side_effect = _s3_error("404")
    s3.create_multipart_upload.side_effect = _s3_error("NoSuchBucket")
    payload = _payload(
        inputs=[("in", "s3://bucket/owner/in/missing.zarr"), ("in2", "s3://missing-bucket/item.zarr")],
        outputs=[("out", "s3://missing-out-bucket/owner/out/uuid.zarr")],
    )

    assert _problems(payload) == [
        "- in: no object found at 's3://bucket/owner/in/missing.zarr'",
        "- in2: the bucket 'missing-bucket' doesn't exist",
        "- out: the bucket 'missing-out-bucket' doesn't exist",
    ]


def test_check_storage_access_denied(s3):
    """The products that can't be listed, read or written are reported."""

    def list_objects_v2(**kwargs):
        if kwargs["Bucket"] == "broken":
            raise _s3_error("InternalError")
        raise _s3_error("AccessDenied")

    s3.list_objects_v2.side_effect = list_objects_v2
    s3.head_object.side_effect = _s3_error("403")
    s3.create_multipart_upload.side_effect = _s3_error("AccessDenied")

    problems = _problems(
        _payload(
            inputs=[("in", "s3://bucket/in.zarr"), ("broken", "s3://broken/in.zarr")],
            outputs=[("out", "s3://bucket/o/1.zarr")],
        ),
    )

    assert problems[0].startswith("- in: can't read 's3://bucket/in.zarr'")
    assert problems[1].startswith("- broken: can't list the objects under 's3://broken/in.zarr'")
    assert problems[2].startswith("- out: can't write 's3://bucket/o/1.zarr'")


def test_check_storage_access_write_check_not_aborted(s3, mocker):
    """An output whose check upload can't be aborted is writable: only a warning is logged."""
    s3.abort_multipart_upload.side_effect = _s3_error("AccessDenied")
    warning = mocker.spy(storage_access_check.logger, "warning")

    check_storage_access(_payload(outputs=[("out", "s3://bucket/owner/coll/1.zarr")]), [], "job")

    s3.put_object.assert_not_called()
    warning.assert_called_once()
    assert "couldn't be aborted" in warning.call_args.args[0]


@pytest.mark.parametrize(
    "found_key",
    ["owner/in/item.zarr", "owner/in/item.zarr/zarr.json", "owner/in/item.zarr/.zgroup", None],
)
def test_check_storage_access_listing_forbidden(s3, found_key):
    """
    Without the listing permission, the processor can only read a file or a Zarr product from its metadata: the
    input is readable if one of them is found, else the check fails.
    """

    def head_object(**kwargs):
        if kwargs["Key"] != found_key:
            raise _s3_error("404")
        return {}

    s3.list_objects_v2.side_effect = _s3_error("AccessDenied")
    s3.head_object.side_effect = head_object
    payload = _payload(inputs=[("in", "s3://bucket/owner/in/item.zarr")])

    if found_key:
        check_storage_access(payload, [], "job")
    else:
        (problem,) = _problems(payload)
        assert problem.startswith("- in: no object found at 's3://bucket/owner/in/item.zarr', and the objects under")


@pytest.mark.parametrize(
    "all_storage_options, expected",
    [([STORAGE_OPTIONS, STORAGE_OPTIONS], STORAGE_OPTIONS), ([STORAGE_OPTIONS, OTHER_STORAGE_OPTIONS], {}), ([], {})],
)
def test_check_storage_access_temporary_folders(s3, tmp_path, mocker, all_storage_options, expected):
    """
    The temporary folders are written where they will be created: on S3 with the only storage options of the
    payload, else the S3 credentials of the worker, and on the disks, with their env vars expanded.
    """
    mocker.patch.dict(os.environ, {"TMP_ROOT": str(tmp_path)})
    payload = {
        "general_configuration": {
            "temporary__folder": "s3://tmp-bucket/tmp",
            "temporary__folder_local": "${TMP_ROOT}/local",
        },
        "workflow": [{"name": "Unit.1", "parameters": {"temporary_path": str(tmp_path / "tmp")}}],
    }

    check_storage_access(payload, all_storage_options, "job")

    assert s3.storage_options == [expected]
    s3.create_multipart_upload.assert_called_once_with(Bucket="tmp-bucket", Key="tmp/.rspy-write-check")


def test_check_storage_access_disks(tmp_path, monkeypatch):
    """The disk inputs are read, the disk outputs and temporary folders written, relative to the working dir."""
    (tmp_path / "in.zarr").mkdir()
    (tmp_path / "adf.EOF").write_text("")
    monkeypatch.chdir(tmp_path)
    payload = _payload(
        inputs=[("in", str(tmp_path / "in.zarr"))],
        adfs=[("adf", "adf.EOF")],
        outputs=[("internal", str(tmp_path / "run-id" / "internal.zarr"))],
    )
    payload["general_configuration"] = {"temporary__folder": str(tmp_path)}
    payload["workflow"] = [{"name": "Unit.1", "parameters": {"temporary_path": str(tmp_path / "tmp")}}]

    check_storage_access(payload, [], "job")


def test_check_storage_access_disks_problems(tmp_path, mocker):
    """The missing inputs, and the paths that can't be read or written, are all reported."""
    (tmp_path / "unreadable").mkdir()
    (tmp_path / "readonly").mkdir()
    (tmp_path / "file").write_text("")
    forbidden = {str(tmp_path / "unreadable"), str(tmp_path / "readonly")}
    real_access = os.access
    mocker.patch.object(
        storage_access_check.os,
        "access",
        side_effect=lambda path, mode: str(path) not in forbidden and real_access(path, mode),
    )
    payload = _payload(
        inputs=[("missing", str(tmp_path / "missing.zarr")), ("unreadable", str(tmp_path / "unreadable"))],
        adfs=[("adf_l0cfg", "/opt/dask-l0/s3_adf_l0cfg.json")],
        outputs=[("readonly", str(tmp_path / "readonly" / "run" / "out.zarr"))],
    )
    payload["workflow"] = [{"name": "Unit.1", "parameters": {"temporary_path": str(tmp_path / "file" / "tmp")}}]

    assert _problems(payload) == [
        f"- missing: no file or folder found at '{tmp_path}/missing.zarr'",
        f"- unreadable: can't read '{tmp_path}/unreadable'",
        "- adf_l0cfg: no file or folder found at '/opt/dask-l0/s3_adf_l0cfg.json'",
        f"- readonly: can't write '{tmp_path}/readonly/run/out.zarr': the folder '{tmp_path}/readonly' isn't "
        "writable (is the disk mounted on the worker?)",
        f"- Unit.1.temporary_path: can't write '{tmp_path}/file/tmp': '{tmp_path}/file' is not a folder",
    ]


@pytest.mark.parametrize("exists", [True, False])
def test_check_storage_access_generated_adf(s3, exists):
    """
    The REFERENCE_DB of S1 ARD is read if it exists, else it is generated by the processor (reference pipeline) in a
    new folder: its write access is checked instead.
    """
    if not exists:
        s3.list_objects_v2.return_value = {}
        s3.head_object.side_effect = _s3_error("404")
    path = "s3://bucket/owner/s01_adf_refdb/uuid"

    check_storage_access(_payload(adfs=[("REFERENCE_DB", path)]), [], "job")

    if exists:
        s3.create_multipart_upload.assert_not_called()
    else:
        s3.create_multipart_upload.assert_called_once_with(
            Bucket="bucket",
            Key="owner/s01_adf_refdb/uuid/.rspy-write-check",
        )


def test_check_storage_access_generated_adf_problems(s3, tmp_path):
    """A missing REFERENCE_DB that can't be written, or an existing one that can't be read, is reported."""
    s3.list_objects_v2.return_value = {}
    s3.head_object.side_effect = _s3_error("404")
    s3.create_multipart_upload.side_effect = _s3_error("AccessDenied")
    (tmp_path / "file").write_text("")

    problems = _problems(_payload(adfs=[("REFERENCE_DB", "s3://bucket/refdb/uuid")]))
    assert problems[0].startswith("- REFERENCE_DB: can't write 's3://bucket/refdb/uuid'")

    s3.head_object.side_effect = _s3_error("403")
    problems = _problems(_payload(adfs=[("REFERENCE_DB", "s3://bucket/refdb/uuid"), ("other", "s3://bucket/other")]))
    assert problems[0].startswith("- REFERENCE_DB: can't read 's3://bucket/refdb/uuid'")
    assert problems[1].startswith("- other: can't read 's3://bucket/other'")

    assert _problems(_payload(adfs=[("REFERENCE_DB", str(tmp_path / "file" / "uuid"))])) == [
        f"- REFERENCE_DB: can't write '{tmp_path}/file/uuid': '{tmp_path}/file' is not a folder",
    ]
