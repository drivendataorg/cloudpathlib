from urllib.parse import urlparse, parse_qs

from google.api_core import retry
from google.api_core import exceptions
import pytest

from cloudpathlib import GSPath
from cloudpathlib.local import LocalGSPath
from tests.utils import run_isolated


@pytest.mark.parametrize("path_class", [GSPath, LocalGSPath])
def test_gspath_properties(path_class, monkeypatch):
    if path_class == GSPath:
        monkeypatch.setenv("GOOGLE_CLOUD_PROJECT", "fake-project")

    p = path_class("gs://mybucket")
    assert p.blob == ""
    assert p.bucket == "mybucket"

    p2 = path_class("gs://mybucket/")
    assert p2.blob == ""
    assert p2.bucket == "mybucket"


@pytest.mark.parametrize("worker_type", ["process", "thread"])
def test_concurrent_download(gs_rig, tmp_path, worker_type):
    client = gs_rig.client_class(download_chunks_concurrently_kwargs={"worker_type": worker_type})
    p = gs_rig.create_cloud_path("dir_0/file0_0.txt", client=client)
    dl_dir = tmp_path
    assert not (dl_dir / p.name).exists()
    p.download_to(dl_dir)
    assert (dl_dir / p.name).is_file()


def test_as_url(gs_rig):
    p: GSPath = gs_rig.create_cloud_path("dir_0/file0_0.txt")
    public_url = p.as_url()
    public_url_parts = urlparse(public_url)
    assert public_url_parts.hostname and public_url_parts.hostname.startswith(
        "storage.googleapis.com"
    )
    assert public_url_parts.path.endswith("file0_0.txt")

    expire_seconds = 3600
    presigned_url = p.as_url(presign=True, expire_seconds=expire_seconds)
    parts = urlparse(presigned_url)
    query_params = parse_qs(parts.query)
    assert parts.path.endswith("file0_0.txt")
    assert query_params["X-Goog-Expires"] == [str(expire_seconds)]
    assert "X-Goog-Algorithm" in query_params
    assert "X-Goog-Credential" in query_params
    assert "X-Goog-Date" in query_params
    assert "X-Goog-SignedHeaders" in query_params
    assert "X-Goog-Signature" in query_params


@pytest.mark.parametrize(
    "contents",
    [
        "hello world",
        "another test case",
    ],
)
def test_md5_property(contents, gs_rig, monkeypatch):
    def _calculate_b64_wrapped_md5_hash(contents: str) -> str:
        # https://cloud.google.com/storage/docs/json_api/v1/objects
        from base64 import b64encode
        from hashlib import md5

        contents_md5_bytes = md5(contents.encode()).digest()
        b64string = b64encode(contents_md5_bytes).decode()
        return b64string

    # if USE_LIVE_CLOUD this doesn't have any effect
    expected_hash = _calculate_b64_wrapped_md5_hash(contents)
    monkeypatch.setenv("MOCK_EXPECTED_MD5_HASH", expected_hash)

    p: GSPath = gs_rig.create_cloud_path("dir_0/file0_0.txt")
    p.write_text(contents)
    assert p.md5 == expected_hash


def test_timeout_and_retry(gs_rig):
    custom_retry = retry.Retry(
        timeout=0.50,
        predicate=retry.if_exception_type(exceptions.ServerError),
    )

    fast_timeout_client = gs_rig.client_class(timeout=0.00001, retry=custom_retry)

    with pytest.raises(Exception) as exc_info:
        p = gs_rig.create_cloud_path("dir_0/file0_0.txt", client=fast_timeout_client)
        p.write_text("hello world " * 10000)

        assert "timed out" in str(exc_info.value)

    # can't force retries to happen in live cloud tests, so skip
    if not gs_rig.live_server:
        custom_retry = retry.Retry(
            initial=1.0,
            multiplier=1.0,
            timeout=15.0,
            predicate=retry.if_exception_type(exceptions.ServerError),
        )

        p = gs_rig.create_cloud_path(
            "dir_0/file0_0.txt", client=gs_rig.client_class(retry=custom_retry)
        )
        p.write_text("hello world")

        assert custom_retry.mocked_retries == 1


# ---- import-time fallbacks for optional / missing GCS modules ----------------------------
#
# These run in a subprocess: reloading gsclient in-process would re-register a new GSClient
# class with the implementation registry and desynchronise every other test.


def test_import_without_google_cloud_storage():
    """With the GCS SDK missing, the module imports, marks the dependency as unavailable, and
    leaves the optional transfer manager unset."""
    out = run_isolated(
        ["google.cloud.storage.client"],
        "import cloudpathlib.gs.gsclient as gsclient\n"
        'print(gsclient.implementation_registry["gs"].dependencies_loaded, '
        "gsclient.transfer_manager is None)",
    )
    assert out == "False True"


def test_import_xml_multipart_from_resumable_media_fallback():
    """Older google-cloud-storage versions ship the XML multipart classes in
    google-resumable-media instead of the storage package."""
    out = run_isolated(
        ["google.cloud.storage._media.requests"],
        "import cloudpathlib.gs.gsclient as gsclient\n"
        "import google.resumable_media.requests as fallback\n"
        "print(gsclient.XMLMPUContainer is fallback.XMLMPUContainer)",
    )
    assert out == "True"


def test_streaming_write_requires_xml_multipart_support():
    """Without any XML multipart implementation, reads still work but a streaming write fails
    with an actionable error."""
    out = run_isolated(
        ["google.cloud.storage._media.requests", "google.resumable_media.requests"],
        "import cloudpathlib.gs.gsclient as gsclient\n"
        "from cloudpathlib.exceptions import CloudPathNotImplementedError\n"
        "print(gsclient.XMLMPUContainer is None, gsclient.XMLMPUPart is None)\n"
        "client = gsclient.GSClient.__new__(gsclient.GSClient)  # no credentials needed\n"
        "try:\n"
        "    gsclient.GSClient._initiate_multipart_upload(client, None)\n"
        "except CloudPathNotImplementedError as e:\n"
        "    print(e)",
    )
    assert out.splitlines()[0] == "True True"
    assert "google-cloud-storage 2.10 or newer" in out


def test_bytes_multipart_part_cannot_be_uploaded_twice():
    from cloudpathlib.gs.gsclient import _bytes_mpu_part_class

    part = _bytes_mpu_part_class()("https://storage.googleapis.com/b/o", "upload-1", b"abc", 1)
    method, url, body, _headers = part._prepare_upload_request()
    assert (method, body) == ("PUT", b"abc")
    assert url.endswith("?partNumber=1&uploadId=upload-1")

    part._finished = True
    with pytest.raises(ValueError, match="already been uploaded"):
        part._prepare_upload_request()


def test_dir_placeholder_blob_is_dir(gs_rig, monkeypatch):
    p_slash = gs_rig.create_cloud_path("placeholder_dir/")
    p_no_slash = gs_rig.create_cloud_path("placeholder_dir")

    if gs_rig.live_server:
        bucket = p_slash.client.client.bucket(p_slash.bucket)
        bucket.blob(p_slash.blob).upload_from_string("")
    else:
        from types import SimpleNamespace
        from tests.mock_clients.mock_gs import MockBucket

        placeholder_blob = SimpleNamespace(name=p_slash.blob, size=0)
        orig_get_blob = MockBucket.get_blob
        orig_list_blobs = MockBucket.list_blobs

        def fake_get_blob(self, blob):
            if blob == p_slash.blob:
                return placeholder_blob
            return orig_get_blob(self, blob)

        def fake_list_blobs(self, max_results=None, prefix=None, delimiter=None):
            if prefix == p_slash.blob:
                return [placeholder_blob]
            return orig_list_blobs(
                self, max_results=max_results, prefix=prefix, delimiter=delimiter
            )

        monkeypatch.setattr(MockBucket, "get_blob", fake_get_blob)
        monkeypatch.setattr(MockBucket, "list_blobs", fake_list_blobs)

    assert p_no_slash.exists()
    assert p_no_slash.is_dir()
    assert not p_no_slash.is_file()

    assert p_slash.exists()
    assert p_slash.is_dir()
    assert not p_slash.is_file()

    regular_file = gs_rig.create_cloud_path("dir_0/file0_0.txt")
    assert regular_file.exists()
    assert regular_file.is_file()
    assert not regular_file.is_dir()
