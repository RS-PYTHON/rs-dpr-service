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
Check, in the driver and Dask workers before triggering the DPR processor, that the processor can read its inputs
and ADFs and write its outputs and temporary files, on S3 and on the local disks.

The checks run where the processor runs: they see the disks mounted on the worker and the files of its image (e.g.
the configuration files of the L0 processors), and access S3 with s3fs, like the processor: with the storage options
of the payload (only those of s3fs), else the S3 credentials of the worker environment.

This module is uploaded to the dask cluster: only import the standard library at the top of it.
"""

import inspect
import json
import logging
import os
import posixpath
from typing import Any
from urllib.parse import urlparse

# Don't use rs_dpr_service.utils.logging, it's not forwarded to the client
logger = logging.getLogger(__name__)
logger.setLevel(logging.DEBUG)

# Error codes of a missing bucket
MISSING_BUCKET_CODES = ("404", "NoSuchBucket")

# Error codes of a forbidden access
FORBIDDEN_CODES = ("403", "AccessDenied", "Forbidden")

# Error codes of a missing object
MISSING_OBJECT_CODES = ("404", "NoSuchKey")

# Metadata files that exist in a Zarr product folder (v3, then v2)
ZARR_METADATA_FILES = ("zarr.json", ".zgroup", ".zmetadata")

# Key, under the path of an output, of the multipart upload started then aborted to check its write access
WRITE_CHECK_KEY = ".rspy-write-check"

# URL schemes of the disk paths
DISK_SCHEMES = ("", "file")

# ADFs that the processor generates when they don't exist yet, instead of reading them: the REFERENCE_DB of S1 ARD,
# written in a new folder by the reference pipeline and read by the other pipelines. A missing one is checked for
# writing.
GENERATED_ADFS = ("REFERENCE_DB",)

# (name used in the error messages, path, s3fs storage options)
StoragePath = tuple[str, str, dict | None]


def _expand_env_vars(data: Any) -> Any:
    """Expand the env vars of the payload values, as the processor does"""
    if isinstance(data, dict):
        return {key: _expand_env_vars(value) for key, value in data.items()}
    if isinstance(data, list):
        return [_expand_env_vars(value) for value in data]
    return os.path.expandvars(data) if isinstance(data, str) else data


def _storage_options(entry: dict, params_key: str) -> dict | None:
    """Return the storage options of an input, ADF or output of the payload"""
    return (entry.get(params_key) or entry.get("store_params") or {}).get("storage_options")


def _temporary_folder_options(all_storage_options: list[dict]) -> dict | None:
    """
    Return the storage options of the temporary folder: its secret alias is written from the only credentials of the
    payload products (see ProcessorCaller.write_secret_conf_files), else the processor uses the S3 credentials of
    the worker environment.
    """
    if len({json.dumps(options, sort_keys=True) for options in all_storage_options}) == 1:
        return all_storage_options[0]
    return None


def _payload_paths(payload: dict, all_storage_options: list[dict]) -> tuple[list[StoragePath], list[StoragePath]]:
    """Return the paths to read and to write in the payload"""
    io = payload.get("io") or {}
    to_read: list[StoragePath] = [
        (entry["id"], entry["path"], _storage_options(entry, params_key))
        for key, params_key in (("input_products", "reader_params"), ("adfs", "adf_params"))
        for entry in io.get(key) or []
        if entry.get("path")
    ]
    to_write: list[StoragePath] = [
        (entry["id"], entry["path"], _storage_options(entry, "writer_params"))
        for entry in io.get("output_products") or []
        if entry.get("path")
    ]
    general_configuration = payload.get("general_configuration") or {}
    for key in ("temporary__folder", "temporary__folder_local"):
        if path := general_configuration.get(key):
            to_write.append((key, path, _temporary_folder_options(all_storage_options)))
    for step in payload.get("workflow") or []:
        if path := (step.get("parameters") or {}).get("temporary_path"):
            to_write.append((f"{step.get('name')}.temporary_path", path, None))

    # Only check the paths on S3 or on the disks, not the other URLs (e.g. https URLs with secrets, such as the DEM)
    def checked(paths: list[StoragePath]) -> list[StoragePath]:
        return [entry for entry in paths if isinstance(entry[1], str) and _scheme(entry[1]) in ("s3", *DISK_SCHEMES)]

    return checked(to_read), checked(to_write)


def _s3_file_system(storage_options: dict | None):
    """
    Return the s3fs file system of the storage options of a product.

    The storage options are given to the processor, which may use other libraries than s3fs to access S3, with their
    own options: e.g. the obstore retry_config of the EOPF uploads. s3fs gives the options that it doesn't know to the
    aiobotocore session, which rejects them, so only the parameters of s3fs.S3FileSystem are kept.
    """
    import s3fs  # pylint: disable=import-outside-toplevel

    # Read the parameters from s3fs.core, as the tests mock s3fs.S3FileSystem
    parameters = inspect.signature(s3fs.core.S3FileSystem.__init__).parameters
    s3fs_options = {
        key: value
        for key, value in (storage_options or {}).items()
        if key in parameters and parameters[key].kind is not inspect.Parameter.VAR_KEYWORD
    }
    return s3fs.S3FileSystem(**s3fs_options)


def _scheme(path: str) -> str:
    return urlparse(path).scheme.lower()


def _disk_path(path: str) -> str:
    """Return the path on the disk of a local path or file:// URL, relative to the working directory"""
    return os.path.abspath(urlparse(path).path if _scheme(path) == "file" else path)


def _split_s3_path(path: str) -> tuple[str, str]:
    """Return the bucket and the key of an S3 path"""
    parsed = urlparse(path)
    return parsed.netloc, parsed.path.lstrip("/")


def _error_code(error: OSError) -> str:
    """Return the S3 error code of an s3fs error, from the botocore error that caused it"""
    response = getattr(error.__cause__, "response", None) or {}
    return str(response.get("Error", {}).get("Code", ""))


def _check_s3_read(fs, path: str) -> tuple[str | None, bool]:  # pylint: disable=too-many-return-statements
    """
    Check that the object(s) of an S3 path can be read: the first object of its folder, else the object of its key.

    If the listing is forbidden, the processor can only read a file or a Zarr product, from its metadata: so the
    object of the key is read, else the metadata of the Zarr product.

    Returns:
        The problem, or None if they can be read, and whether the problem is that no object exists at the path.
    """
    bucket, key = _split_s3_path(path)
    key = key.rstrip("/")
    listing_error = None
    try:
        # List the folder itself, not the other products that start with the same name (e.g. item.zarr.zip)
        contents = fs.call_s3("list_objects_v2", Bucket=bucket, Prefix=f"{key}/", MaxKeys=1).get("Contents", [])
    except OSError as error:
        if _error_code(error) in MISSING_BUCKET_CODES:
            return f"the bucket {bucket!r} doesn't exist", False
        if _error_code(error) not in FORBIDDEN_CODES:
            return f"can't list the objects under {path!r}: {error}", False
        listing_error = error
        contents = []

    candidates = [obj["Key"] for obj in contents] or [key]
    if listing_error is not None:
        candidates += [posixpath.join(key, name) for name in ZARR_METADATA_FILES]
    for candidate in candidates:
        try:
            # HeadObject needs the same permission as GetObject
            fs.call_s3("head_object", Bucket=bucket, Key=candidate)
            return None, False
        except OSError as error:
            if _error_code(error) not in MISSING_OBJECT_CODES:
                return f"can't read {path!r}: {error}", False

    if listing_error is not None:
        return f"no object found at {path!r}, and the objects under it can't be listed: {listing_error}", True
    return f"no object found at {path!r}", True


def _check_s3_write(fs, path: str) -> tuple[str | None, str | None]:
    """
    Check that an S3 output path can be written, without writing any object: a multipart upload is started under
    the path, which needs the same permission as writing an object (s3:PutObject), then aborted.

    Returns:
        The problem, or None if it can be written, and a warning if the multipart upload couldn't be aborted.
    """
    bucket, key = _split_s3_path(path)
    check_key = posixpath.join(key.rstrip("/"), WRITE_CHECK_KEY)
    try:
        upload_id = fs.call_s3("create_multipart_upload", Bucket=bucket, Key=check_key)["UploadId"]
    except OSError as error:
        if _error_code(error) in MISSING_BUCKET_CODES:
            return f"the bucket {bucket!r} doesn't exist", None
        return f"can't write {path!r}: {error}", None
    try:
        fs.call_s3("abort_multipart_upload", Bucket=bucket, Key=check_key, UploadId=upload_id)
    except OSError as error:
        return None, (
            f"the multipart upload {upload_id!r} of 's3://{bucket}/{check_key}' that checks the write access "
            f"couldn't be aborted, it doesn't create any object: {error}"
        )
    return None, None


def _check_disk_read(path: str) -> tuple[str | None, bool]:
    """
    Check that a file or folder of a disk can be read.

    Returns:
        The problem, or None if it can be read, and whether the problem is that the path doesn't exist.
    """
    if not os.path.exists(path):
        return f"no file or folder found at {path!r}", True
    # The content of a folder can be listed and read only with the execute permission
    mode = os.R_OK | os.X_OK if os.path.isdir(path) else os.R_OK
    if not os.access(path, mode):
        return f"can't read {path!r}", False
    return None, False


def _check_disk_write(path: str) -> str | None:
    """
    Check that a file or folder of a disk can be written: in the path itself if it is an existing folder, else in
    its closest existing parent folder, where the processor creates it.

    Returns:
        The problem, or None if it can be written.
    """
    folder = path
    while not os.path.exists(folder):
        folder = os.path.dirname(folder)
    if not os.path.isdir(folder):
        return f"can't write {path!r}: {folder!r} is not a folder"
    if not os.access(folder, os.W_OK | os.X_OK):
        return f"can't write {path!r}: the folder {folder!r} isn't writable (is the disk mounted on the worker?)"
    return None


def check_storage_access(payload: dict, all_storage_options: list[dict], job_id: str) -> None:
    """
    Check that the processor can read its inputs and ADFs, and write its outputs and temporary files, on S3 and on
    the disks of the worker, so that an access problem fails the job before the processing and not after it.

    The other paths (e.g. https URLs with secrets, such as the DEM) are not checked. A missing ADF that the processor
    generates (see GENERATED_ADFS) is checked for writing instead.

    Args:
        payload: Payload contents, with the paths and the storage options given to the processor.
        all_storage_options: Storage options of all the products of the payload.
        job_id: Job id, used in the logs.

    Raises:
        RuntimeError: With all the access problems found.
    """
    to_read, to_write = _payload_paths(_expand_env_vars(payload), _expand_env_vars(all_storage_options))
    if not to_read and not to_write:
        return
    logger.info(
        f"[JOB:{job_id}] Check the read access of {[entry[0] for entry in to_read]} "
        f"and the write access of {[entry[0] for entry in to_write]}",
    )

    problems: list[str] = []
    for name, path, storage_options in to_read:
        if _scheme(path) == "s3":
            # NOTE: s3fs caches its instances, so they are shared by the products with the same storage options
            problem, missing = _check_s3_read(_s3_file_system(storage_options), path)
        else:
            problem, missing = _check_disk_read(_disk_path(path))
        if missing and name in GENERATED_ADFS:
            logger.info(f"[JOB:{job_id}] {name} doesn't exist yet, the processor generates it: check its write access")
            to_write.append((name, path, storage_options))
        elif problem:
            problems.append(f"{name}: {problem}")
    for name, path, storage_options in to_write:
        warning = None
        if _scheme(path) == "s3":
            problem, warning = _check_s3_write(_s3_file_system(storage_options), path)
        else:
            problem = _check_disk_write(_disk_path(path))
        if problem:
            problems.append(f"{name}: {problem}")
        if warning:
            logger.warning(f"[JOB:{job_id}] {name}: {warning}")

    if problems:
        raise RuntimeError("The processor can't access its products:\n- " + "\n- ".join(problems))
    logger.info(
        f"[JOB:{job_id}] ✅ The processor can read its inputs and ADFs and write its outputs and temporary files",
    )
