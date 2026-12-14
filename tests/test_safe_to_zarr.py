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

"""Unit tests for the S3 storage options of the SAFE to Zarr conversion."""

import json
import shutil
import zipfile
from pathlib import Path

import pytest
import s3fs
from eopf.common.file_utils import AnyPath  # type: ignore
from eopf.common.file_utils import _storage_options_to_obstore_kwargs  # type: ignore

from rs_dpr_service import safe_to_zarr


@pytest.fixture(autouse=True)
def s3_env(monkeypatch):
    """S3 connection environment variables of the conversion."""
    monkeypatch.setenv("S3_ACCESSKEY", "access")
    monkeypatch.setenv("S3_SECRETKEY", "secret")
    monkeypatch.setenv("S3_ENDPOINT", "https://s3.test")
    monkeypatch.setenv("S3_REGION", "region")


def test_download_options_retry_the_failed_reads(blockbuster):
    """The s3fs download of the SAFE product resumes the failed reads, with long timeouts and botocore retries."""
    # s3fs creates its botocore client in its own event loop thread, with blocking calls (reading botocore data files)
    blockbuster.deactivate()
    fs = AnyPath.cast("s3://bucket/product.SAFE", **safe_to_zarr.s3_storage_options(download=True)).fs
    assert isinstance(fs, s3fs.S3FileSystem)
    # One request per file: the reads of the sequential s3fs downloads are retried and resumed, not the concurrent ones
    assert fs.max_concurrency == 1
    assert fs.config_kwargs == {
        "connect_timeout": safe_to_zarr.S3_CONNECT_TIMEOUT,
        "read_timeout": safe_to_zarr.S3_READ_TIMEOUT,
        "retries": {"mode": "standard", "total_max_attempts": safe_to_zarr.S3_MAX_ATTEMPTS},
    }
    assert fs.client_kwargs == {"endpoint_url": "https://s3.test", "region_name": "region"}
    # All the options are s3fs options: none is given to the aiobotocore session, which would fail
    assert not fs.kwargs
    client = fs.connect()
    assert client.meta.config.read_timeout == safe_to_zarr.S3_READ_TIMEOUT
    assert client.meta.config.connect_timeout == safe_to_zarr.S3_CONNECT_TIMEOUT
    assert client.meta.config.retries["total_max_attempts"] == safe_to_zarr.S3_MAX_ATTEMPTS


def test_upload_options_give_the_timeouts_to_obstore():
    """The obstore upload of the Zarr product gets the timeouts, and no s3fs specific download option."""
    options = safe_to_zarr.s3_storage_options()
    assert "max_concurrency" not in options
    assert "retries" not in options
    obstore_kwargs = _storage_options_to_obstore_kwargs(options)
    assert obstore_kwargs["client_options"] == {
        "connect_timeout": f"{safe_to_zarr.S3_CONNECT_TIMEOUT}s",
        "read_timeout": f"{safe_to_zarr.S3_READ_TIMEOUT}s",
    }
    assert obstore_kwargs["config"]["endpoint"] == "https://s3.test"


def test_extracted_safe_downloads_and_extracts_the_zip_locally(mocker, tmp_path):
    """A zipped SAFE is downloaded with the download options, extracted locally, then the local files are removed."""
    zip_content = tmp_path / "S1A_TEST.SAFE.zip"
    with zipfile.ZipFile(zip_content, "w") as opened:
        opened.writestr("S1A_TEST.SAFE/manifest.safe", "manifest")
        opened.writestr("S1A_TEST.SAFE/measurement/s1a-iw1-slc-vv.tiff", "tiff")

    file_system = mocker.MagicMock()
    file_system.get.side_effect = lambda _rpath, lpath: shutil.copy(zip_content, lpath)
    file_system_class = mocker.patch.object(safe_to_zarr.s3fs, "S3FileSystem", return_value=file_system)

    with safe_to_zarr.extracted_safe("s3://bucket/path/S1A_TEST.SAFE.zip") as safe_path:
        assert Path(safe_path).name == "S1A_TEST.SAFE"
        assert (Path(safe_path) / "manifest.safe").read_text() == "manifest"
        assert (Path(safe_path) / "measurement" / "s1a-iw1-slc-vv.tiff").is_file()
        # The local archive is removed after its extraction
        assert not (Path(safe_path).parent.parent / "archive.zip").exists()

    file_system_class.assert_called_once_with(**safe_to_zarr.s3_storage_options(download=True))
    assert file_system.get.call_args.args[0] == "s3://bucket/path/S1A_TEST.SAFE.zip"
    assert not Path(safe_path).exists()


def test_extracted_safe_requires_one_safe_directory(mocker, tmp_path):
    """An archive without a SAFE directory at its root is rejected."""
    zip_content = tmp_path / "other.zip"
    with zipfile.ZipFile(zip_content, "w") as opened:
        opened.writestr("other/file.txt", "content")
    file_system = mocker.MagicMock()
    file_system.get.side_effect = lambda _rpath, lpath: shutil.copy(zip_content, lpath)
    mocker.patch.object(safe_to_zarr.s3fs, "S3FileSystem", return_value=file_system)

    with pytest.raises(ValueError, match="must contain one SAFE directory"):
        with safe_to_zarr.extracted_safe("s3://bucket/path/other.zip"):
            pass


@pytest.mark.parametrize("zipped", [False, True])
def test_main_converts_the_local_safe(mocker, monkeypatch, tmp_path, zipped):
    """
    A SAFE directory is staged by EOPF, a zipped SAFE is extracted locally and converted without staging.
    """
    safe_uri = "s3://bucket/path/S1A_TEST.SAFE" + (".zip" if zipped else "")
    local_safe = str(tmp_path / "S1A_TEST.SAFE")
    extracted_safe = mocker.patch.object(safe_to_zarr, "extracted_safe")
    extracted_safe.return_value.__enter__.return_value = local_safe
    hook = mocker.patch.object(safe_to_zarr, "s1ard_format_hook")
    hook.return_value.__enter__.return_value = False
    convert = mocker.patch.object(safe_to_zarr, "convert")
    cfg = {"safe_uri": safe_uri, "zarr_uri": "s3://out/S1A_TEST.zarr"}
    monkeypatch.setattr(safe_to_zarr.sys, "argv", ["safe_to_zarr", json.dumps(cfg)])

    safe_to_zarr.main()

    hook.assert_called_once_with(safe_uri)
    source_path = convert.call_args.args[0]
    kwargs = convert.call_args.kwargs
    if zipped:
        extracted_safe.assert_called_once_with(safe_uri)
        assert source_path == local_safe
        assert kwargs["source_store_kwargs"] == {}
        assert kwargs["stage_source"] is False
    else:
        extracted_safe.assert_not_called()
        assert source_path == safe_uri
        assert kwargs["source_store_kwargs"] == {"storage_options": safe_to_zarr.s3_storage_options(download=True)}
        assert kwargs["stage_source"] is True
    assert kwargs["stage_target"] is True
    assert kwargs["target_store_kwargs"]["storage_options"] == safe_to_zarr.s3_storage_options()
