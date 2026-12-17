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
Convert a legacy product (safe format) product to Zarr format using EOPF.

References:
- EOPF documentation: https://cpm.pages.eopf.copernicus.eu/eopf-cpm/main/index.html

Runs in the CPM conversion Job, using the local threaded Dask scheduler.

The Sentinel-1 IW/EW SLC products are written in the format expected by the S1 ARD processor, which is NOT
compatible with the CPM 3.0.0 SLC model: see rs_dpr_service.s1_slc_s1ard_format.
"""

import contextlib
import importlib
import json
import os
import sys
import tempfile
import traceback
import zipfile
from collections.abc import Iterator
from pathlib import Path

import eopf  # type: ignore
import s3fs
from eopf.store.convert import convert  # type: ignore

#: Number of attempts of each S3 request (botocore retries, for the s3fs download of the SAFE product)
S3_MAX_ATTEMPTS = 10
#: Timeouts of the S3 connections, in seconds. The read timeout applies to each read of a response: a slow but alive
#: object storage is waited for, a stalled connection is detected and retried.
S3_CONNECT_TIMEOUT = 60
S3_READ_TIMEOUT = 300


def s3_storage_options(download: bool = False) -> dict:
    """
    Return the S3 storage options of the EOPF conversion, from the environment variables.

    The timeouts and retries make the conversion work with a slow or degraded object storage:
    - the s3fs download of the SAFE product (stage_source) uses the botocore client options (config_kwargs);
    - the obstore upload of the Zarr product (stage_target) gets the timeouts translated by EOPF from config_kwargs,
      and retries with the obstore default retry configuration.

    Args:
        download: True for the options of the download of the SAFE product with s3fs.
    """
    options: dict = {
        "key": os.environ["S3_ACCESSKEY"],
        "secret": os.environ["S3_SECRETKEY"],
        "client_kwargs": {
            "endpoint_url": os.environ["S3_ENDPOINT"],
            "region_name": os.environ["S3_REGION"],
        },
        "config_kwargs": {
            "connect_timeout": S3_CONNECT_TIMEOUT,
            "read_timeout": S3_READ_TIMEOUT,
            "retries": {"mode": "standard", "total_max_attempts": S3_MAX_ATTEMPTS},
        },
    }
    if download:
        # By default, s3fs downloads the large files (e.g. the Sentinel-1 measurement TIFF files) with up to 10
        # concurrent range requests per file, whose reads are never retried: a single read timeout on a slow object
        # storage fails the whole download, and the conversion. With one request per file, s3fs retries the failed
        # reads (5 times, s3fs.S3FileSystem.retries) and resumes the download where it stopped. The files of the
        # product are still downloaded in parallel.
        options["max_concurrency"] = 1
    return options


@contextlib.contextmanager
def extracted_safe(zip_uri: str) -> Iterator[str]:
    """
    Download a zipped SAFE product from S3 and extract it in a local temporary directory, removed on exit.

    The archive is downloaded with one streamed request, whose failed reads are retried and resumed, and removed
    after its extraction. The archive on S3 is not modified.

    Yields:
        The local path of the SAFE directory of the archive.
    """
    with tempfile.TemporaryDirectory(prefix="safe_to_zarr_") as tmp:
        archive = Path(tmp) / "archive.zip"
        extract_dir = Path(tmp) / "extracted"
        print(f"Download {zip_uri!r} to {str(archive)!r}", flush=True)
        s3fs.S3FileSystem(**s3_storage_options(download=True)).get(zip_uri, str(archive))
        print(f"Extract {str(archive)!r}", flush=True)
        with zipfile.ZipFile(archive) as opened:
            # zipfile sanitizes the member paths: the files are extracted under extract_dir only
            opened.extractall(extract_dir)
        archive.unlink()
        safe_dirs = [path for path in extract_dir.iterdir() if path.is_dir() and path.suffix.upper() == ".SAFE"]
        if len(safe_dirs) != 1:
            raise ValueError(f"The archive {zip_uri!r} must contain one SAFE directory, not {safe_dirs}")
        yield str(safe_dirs[0])


@contextlib.contextmanager
def s1ard_format_hook(safe_uri: str) -> Iterator[bool]:
    """
    Within this context, the EOPF conversion of a Sentinel-1 IW/EW SLC product writes it in the S1 ARD format.

    The EOPF convert() function reads the SAFE product with open_datatree, then writes the DataTree. We wrap
    open_datatree to transform the DataTree in between: lazily, without copying the measurement data.

    Yields:
        True if the product is a Sentinel-1 IW/EW SLC product, converted in the S1 ARD format.
    """
    # pylint: disable=import-outside-toplevel
    from rs_dpr_service import s1_slc_s1ard_format

    if not s1_slc_s1ard_format.is_s1_topsar_slc_safe(safe_uri):
        yield False
        return

    eopf_convert = importlib.import_module("eopf.store.convert")
    open_datatree = getattr(eopf_convert, "open_datatree")

    def open_in_s1ard_format(path, *args, **kwargs):
        if str(path).startswith("s3://"):
            raise ValueError(f"The SAFE product must be staged locally to be converted in the S1 ARD format: {path}")
        return s1_slc_s1ard_format.to_s1ard_format(open_datatree(path, *args, **kwargs), str(path))

    setattr(eopf_convert, "open_datatree", open_in_s1ard_format)
    try:
        yield True
    finally:
        setattr(eopf_convert, "open_datatree", open_datatree)


def main():
    """
    Convert from legacy product (safe format) into Zarr format using EOPF in a subprocess.

    Usage: python -m rs_dpr_service.safe_to_zarr '<json_string>' [<result_fd>]

    The conversion result is printed, and also written into the inherited file descriptor <result_fd>
    (the write end of a pipe) if given, so the caller can read it without parsing the logs.
    """
    if len(sys.argv) < 2:
        print("Usage: python safe_to_zarr.py '<json_string>' [<result_fd>]", file=sys.stderr)
        sys.exit(1)

    try:
        cfg = json.loads(sys.argv[1])
    except json.JSONDecodeError as e:
        print(f"Failed to decode config JSON: {e}", file=sys.stderr)
        sys.exit(1)

    # Converting a legacy product stored in a s3 bucket (safe format) into new Zarr format
    safe_uri = cfg["safe_uri"]
    zarr_uri = cfg["zarr_uri"]
    # EOPF uploads to S3 with obstore, which only allows https endpoints by default
    if os.environ["S3_ENDPOINT"].startswith("http://"):
        os.environ["AWS_ALLOW_HTTP"] = "true"
    try:
        with contextlib.ExitStack() as stack:
            if safe_uri.lower().endswith(".zip"):
                # Zipped SAFE: downloaded and extracted locally here, converted from the local SAFE directory
                source_path = stack.enter_context(extracted_safe(safe_uri))
                source_store_kwargs: dict = {}
                stage_source = False
            else:
                # SAFE directory: stage_source downloads it locally
                source_path = safe_uri
                source_store_kwargs = {"storage_options": s3_storage_options(download=True)}
                stage_source = True
            s1ard_format = stack.enter_context(s1ard_format_hook(safe_uri))
            # stage_target: write the Zarr locally, then upload it to S3.
            convert(
                source_path,
                zarr_uri,
                source_store_kwargs=source_store_kwargs,
                target_store_kwargs={
                    "storage_options": s3_storage_options(),
                    "zarr_format": cfg.get("zarr_format", 2),
                },
                stage_source=stage_source,
                stage_target=True,
            )

        result_dict = {
            "message": "Conversion finished",
            "eopf_version": eopf.__version__,
            "safe_uri": safe_uri,
            "zarr_uri": zarr_uri,
        }
        if s1ard_format:
            # pylint: disable=import-outside-toplevel
            from rs_dpr_service.s1_slc_s1ard_format import S1ARD_FORMAT_PROPERTIES

            result_dict["product_format"] = S1ARD_FORMAT_PROPERTIES["rspy:product_format"]
            result_dict["warning"] = S1ARD_FORMAT_PROPERTIES["rspy:product_format_description"]
        result = json.dumps(result_dict)
        print(result)
        if len(sys.argv) > 2:
            with os.fdopen(int(sys.argv[2]), "w", encoding="utf-8") as result_file:
                result_file.write(result)
    except Exception as e:  # pylint: disable=broad-exception-caught
        traceback.print_exc()
        print(f"Conversion failed safe_to_zarr: {e}", file=sys.stderr)
        sys.exit(1)


if __name__ == "__main__":
    main()
