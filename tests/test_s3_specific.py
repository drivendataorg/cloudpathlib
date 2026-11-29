from concurrent.futures import ProcessPoolExecutor
from itertools import islice
from multiprocessing import Manager
import os
from time import sleep
import time
from unittest.mock import patch

from urllib.parse import urlparse, parse_qs
import pytest

from boto3.s3.transfer import TransferConfig
import botocore
from cloudpathlib import S3Client, S3Path
from cloudpathlib.enums import FileCacheMode
from cloudpathlib.exceptions import CloudPathException, NoStatPermissionError
from cloudpathlib.local import LocalS3Path
import psutil


@pytest.mark.parametrize("path_class", [S3Path, LocalS3Path])
def test_s3path_properties(path_class):
    p = path_class("s3://bucket")
    assert p.key == ""
    assert p.bucket == "bucket"

    p2 = path_class("s3://bucket/")
    assert p2.key == ""
    assert p2.bucket == "bucket"


def test_transfer_config(s3_rig, tmp_path):
    transfer_config = TransferConfig(multipart_threshold=50)
    client = s3_rig.client_class(boto3_transfer_config=transfer_config)
    assert client.boto3_transfer_config.multipart_threshold == 50
    # check defaults are inherited as well
    assert client.boto3_transfer_config.use_threads

    # download
    client.set_as_default_client()
    p = s3_rig.create_cloud_path("dir_0/file0_0.txt")

    dl_dir = tmp_path
    assert not (dl_dir / p.name).exists()
    p.download_to(dl_dir)

    # we can only check the configs are actually passed on the mock
    if not s3_rig.live_server:
        assert client.s3.download_config == transfer_config

    # upload
    p2 = s3_rig.create_cloud_path("dir_0/file0_0_uploaded.txt")
    assert not p2.exists()
    p2.upload_from(dl_dir / p.name)

    # we can only check the configs are actually passed on the mock
    if not s3_rig.live_server:
        assert client.s3.upload_config == transfer_config

    p2.unlink()


def test_get_metadata_uses_head_object(s3_rig):
    # metadata lookups should use HeadObject, not GetObject (issue #564)
    client = s3_rig.client_class()
    client.set_as_default_client()
    p = s3_rig.create_cloud_path("dir_0/file0_0.txt")

    head_spy = patch.object(client.client, "head_object", wraps=client.client.head_object)
    get_spy = patch.object(client.s3, "ObjectSummary", wraps=client.s3.ObjectSummary)
    with head_spy as head_object, get_spy as object_summary:
        meta = client._get_metadata(p)

    head_object.assert_called_once()
    object_summary.assert_not_called()
    assert set(meta) == {"last_modified", "size", "etag", "content_type", "extra"}


def _download_with_threads(s3_rig, tmp_path, use_threads, pid_queue, start_event):
    """Job used by tests to ensure Transfer config changes are
    actually passed through to boto3 and respected.
    """
    # Let the parent identify this worker and start monitoring before the transfer begins.
    pid_queue.put(os.getpid())
    assert start_event.wait(timeout=30), "parent process never started monitoring"

    transfer_config = TransferConfig(
        max_concurrency=100,
        use_threads=use_threads,
        multipart_chunksize=1 * 1024,
        multipart_threshold=10 * 1024,
    )
    client = s3_rig.client_class(boto3_transfer_config=transfer_config)
    p = client.CloudPath(f"s3://{s3_rig.drive}/{s3_rig.test_dir}/dir_0/file0_to_download.txt")

    assert not p.exists()

    # file should be about 60KB
    text = "lalala" * 10_000
    p.write_text(text)

    assert p.exists()

    # assert not (dl_dir / p.name).exists()
    p.download_to(tmp_path)

    p.unlink()

    assert not p.exists()


def test_transfer_config_live(s3_rig, tmp_path):
    """Tests that boto3 receives and respects the transfer config
    when working with a live backend. Does this by observing
    if the `use_threads` parameter changes to number of threads
    used by a child process that does a download.
    """
    if not s3_rig.live_server:
        pytest.skip("This test only runs against live servers.")

    def _execute_on_subprocess_and_observe(use_threads):
        with Manager() as manager:
            pid_queue = manager.Queue()
            start_event = manager.Event()

            with ProcessPoolExecutor(max_workers=1) as executor:
                job = executor.submit(
                    _download_with_threads,
                    s3_rig=s3_rig,
                    tmp_path=tmp_path,
                    use_threads=use_threads,
                    pid_queue=pid_queue,
                    start_event=start_event,
                )
                worker_process_id = pid_queue.get(timeout=30)
                worker = psutil.Process(worker_process_id)
                start_event.set()

                max_threads = 0

                # timeout after 100 seconds
                for _ in range(1000):
                    n_thread = worker.num_threads()

                    # observe number of threads used
                    max_threads = max(max_threads, n_thread)

                    sleep(0.1)

                    if job.done():
                        _ = job.result()  # raises if job raised
                        break

                return max_threads

    # usually ~3 threads are spun up when use_threads is False
    assert _execute_on_subprocess_and_observe(use_threads=False) < 5

    # usually ~15 threads are spun up when use_threads is True
    assert _execute_on_subprocess_and_observe(use_threads=True) > 10


def test_fake_directories(s3_like_rig):
    """S3 can have "fake" directories created
    either in the AWS S3 Console or by uploading
    a 0 size object ending in a `/`. If these objects
    exist, we want to treat them as directories.

    Note: Our normal tests do _not_ create folders in this
    way, so this test is the only one to exercise these "fake" dirs.

    Ref: https://github.com/boto/boto3/issues/377
    """
    if not s3_like_rig.live_server:
        pytest.skip("This test only runs against live servers.")

    boto3_s3_client = s3_like_rig.client_class._default_client.client

    response = boto3_s3_client.put_object(
        Bucket=f"{s3_like_rig.drive}",
        Body="",
        Key=f"{s3_like_rig.test_dir}/fake_directory/",
    )

    assert response["ResponseMetadata"]["HTTPStatusCode"] == 200

    # test either way of referring to the directory (with and w/o terminal slash)
    fake_dir_slash = s3_like_rig.create_cloud_path("fake_directory/")
    fake_dir_no_slash = s3_like_rig.create_cloud_path("fake_directory")

    for test_case in [fake_dir_no_slash, fake_dir_slash]:
        assert test_case.exists()
        assert test_case.is_dir()
        assert not test_case.is_file()


def test_directories(s3_like_rig):
    """Fixing bug that marks as directories prefixes of existing paths

    Ref: https://github.com/drivendataorg/cloudpathlib/issues/208
    """
    super_path = s3_like_rig.create_cloud_path("dir_0/file0_0.txt")
    assert super_path.exists()
    assert not super_path.is_dir()

    super_path = s3_like_rig.create_cloud_path("dir_0/")
    assert super_path.exists()
    assert super_path.is_dir()

    super_path = s3_like_rig.create_cloud_path("dir_0/file0")
    assert not super_path.exists()
    assert not super_path.is_dir()


def test_no_sign_request(s3_rig, tmp_path):
    """Tests that we can pass no_sign_request to the S3Client and we will
    be able to access public resources but not private ones.
    """
    if not s3_rig.live_server:
        pytest.skip("This test only runs against live servers.")

    client = s3_rig.client_class(no_sign_request=True)

    # unsigned can access public path (part of AWS open data)
    p = client.CloudPath(
        "s3://ladi/Images/FEMA_CAP/2020/70349/DSC_0001_5a63d42e-27c6-448a-84f1-bfc632125b8e.jpg"
    )
    assert p.exists()

    p.download_to(tmp_path)
    assert (tmp_path / p.name).read_bytes() == p.read_bytes()

    # unsigned raises for private S3 file that exists
    p = client.CloudPath(f"s3://{s3_rig.drive}/dir_0/file0_to_download.txt")
    with pytest.raises(botocore.exceptions.ClientError):
        p.exists()


def test_extra_args_via_requester_pays(s3_rig, tmp_path):
    """Tests that we can pass Extra to the S3Client and we will
    be able to use those by leveraging the RequestPayer extra.

    NOTE: Requires AWS S3 credentials where you will pay for
    the requests here (which are a minimal amount).
    """
    if not s3_rig.live_server:
        pytest.skip("This test only runs against live servers.")

    # without the extras, this should raise
    with pytest.raises(botocore.exceptions.ClientError):
        list(s3_rig.path_class("s3://arxiv/pdf/").iterdir())

    client = s3_rig.client_class(extra_args={"RequestPayer": "requester"})

    # unsigned can access public path (axiv bucket is requester pays)
    paths = list(islice(client.CloudPath("s3://arxiv/pdf/").iterdir(), 0, 5))
    assert len(paths) > 0

    # download of a file to the local bucket
    local = client.CloudPath("s3://arxiv/pdf/arXiv_pdf_manifest.xml").download_to(tmp_path)

    assert local.stat().st_size > 0


def test_copy_and_move_pass_copy_extra_args(s3_rig):
    if s3_rig.live_server:
        pytest.skip("This test only runs against mocked S3 backends.")

    copy_args = {
        "SSECustomerAlgorithm": "AES256",
        "SSECustomerKey": "test-key",
        "CopySourceSSECustomerAlgorithm": "AES256",
        "CopySourceSSECustomerKey": "test-key",
    }
    client = s3_rig.client_class(extra_args=copy_args)

    copy_source = s3_rig.create_cloud_path("dir_0/file0_0.txt", client=client)
    copy_target = s3_rig.create_cloud_path("dir_0/file0_0_copy.txt", client=client)
    moved_source = s3_rig.create_cloud_path("dir_0/file0_1.txt", client=client)
    move_target = s3_rig.create_cloud_path("dir_0/file0_1_moved.txt", client=client)

    copy_source.copy(copy_target)
    assert client.s3.last_copy["ExtraArgs"] == copy_args
    assert client.s3.last_copy["Config"] == client.boto3_transfer_config

    moved_source.move(move_target)
    assert client.s3.last_copy["ExtraArgs"] == copy_args
    assert client.s3.last_copy["Config"] == client.boto3_transfer_config


def test_touch_passes_copy_extra_args_without_collision(s3_rig):
    if s3_rig.live_server:
        pytest.skip("This test only runs against mocked S3 backends.")

    # Include Metadata + MetadataDirective in extra_args alongside SSE-C copy keys;
    # touch's copy_from sets those explicitly and must not raise a kwarg collision.
    extra_args = {
        "Metadata": {"user": "set"},
        "MetadataDirective": "COPY",
        "SSECustomerAlgorithm": "AES256",
        "SSECustomerKey": "test-key",
        "CopySourceSSECustomerAlgorithm": "AES256",
        "CopySourceSSECustomerKey": "test-key",
    }
    client = s3_rig.client_class(extra_args=extra_args)
    path = s3_rig.create_cloud_path("dir_0/file0_0.txt", client=client)

    path.touch()

    forwarded = client.s3.last_copy_from
    assert forwarded["MetadataDirective"] == "REPLACE"
    for k in (
        "SSECustomerAlgorithm",
        "SSECustomerKey",
        "CopySourceSSECustomerAlgorithm",
        "CopySourceSSECustomerKey",
    ):
        assert forwarded[k] == extra_args[k]


def test_s3_addressing_style_virtual_passed_to_boto3(s3_rig):
    client = s3_rig.client_class(addressing_style="virtual")

    if s3_rig.live_server:
        assert client.client.meta.config.s3["addressing_style"] == "virtual"
        assert client.s3.meta.client.meta.config.s3["addressing_style"] == "virtual"
    else:
        assert client.sess.client_config.s3["addressing_style"] == "virtual"
        assert client.sess.resource_config.s3["addressing_style"] == "virtual"


def test_sse_c_copy_and_move_live(s3_rig):
    """Live regression test for #500: with SSE-C extras set, copy/move/touch
    must forward the `CopySourceSSECustomer*` keys to the underlying CopyObject
    call. Without that, S3 rejects the request with InvalidRequest because the
    source object was stored with SSE-C and the copy doesn't supply the key.
    """
    if not s3_rig.live_server:
        pytest.skip("This test only runs against live servers.")

    # 32 raw bytes for AES-256. botocore's sse_md5 handler base64-encodes the
    # key and computes the MD5 itself, so we must pass raw bytes (not an
    # already-base64-encoded string, which would get double-encoded).
    sse_key = os.urandom(32)
    sse_args = {
        "SSECustomerAlgorithm": "AES256",
        "SSECustomerKey": sse_key,
        "CopySourceSSECustomerAlgorithm": "AES256",
        "CopySourceSSECustomerKey": sse_key,
    }
    client = s3_rig.client_class(extra_args=sse_args)

    src = s3_rig.create_cloud_path("sse_c/src.txt", client=client)
    copy_dst = s3_rig.create_cloud_path("sse_c/copy_dst.txt", client=client)
    move_src = s3_rig.create_cloud_path("sse_c/move_src.txt", client=client)
    move_dst = s3_rig.create_cloud_path("sse_c/move_dst.txt", client=client)

    payload = "hello sse-c"
    try:
        try:
            src.write_text(payload)
        except Exception as e:
            # Some buckets (including drivendata's CI bucket) have a policy
            # that explicitly blocks SSE-C uploads. We can't exercise the
            # regression there, so skip rather than fail.
            if "blocked upload requests that specify Server Side Encryption" in str(e):
                pytest.skip(f"Bucket policy blocks SSE-C uploads: {e}")
            raise

        # Copy: would fail on master with InvalidRequest because
        # CopySourceSSECustomerKey was filtered out of ExtraArgs.
        src.copy(copy_dst)
        assert copy_dst.read_text() == payload

        # Same-key "touch" exercises the copy_from path.
        src.touch()
        assert src.read_text() == payload

        # Move (cross-key copy + delete source).
        move_src.write_text(payload)
        move_src.move(move_dst)
        assert move_dst.read_text() == payload
        assert not move_src.exists()
    finally:
        for p in (src, copy_dst, move_dst):
            if p.exists():
                p.unlink()


def test_addressing_style_virtual_live(s3_rig):
    """Live regression test for #527: addressing_style='virtual' should produce
    virtual-hosted-style URLs (bucket as subdomain) and still allow normal
    read/write/list operations against a real bucket.
    """
    if not s3_rig.live_server:
        pytest.skip("This test only runs against live servers.")

    client = s3_rig.client_class(addressing_style="virtual")

    # The generated presigned URL should be virtual-hosted (bucket.s3...),
    # not path-style (s3.../bucket/...).
    presigned = client.client.generate_presigned_url(
        "get_object",
        Params={"Bucket": s3_rig.drive, "Key": "any-key"},
    )
    host = urlparse(presigned).netloc
    assert host.startswith(
        f"{s3_rig.drive}."
    ), f"Expected virtual-hosted URL with bucket subdomain, got host={host!r}"

    # Round-trip an object to confirm the client still works end-to-end.
    p = s3_rig.create_cloud_path("addressing_style/hello.txt", client=client)
    try:
        p.write_text("virtual-host works")
        assert p.read_text() == "virtual-host works"
        assert p.exists()
        names = [child.name for child in p.parent.iterdir()]
        assert "hello.txt" in names
    finally:
        if p.exists():
            p.unlink()


def test_aws_endpoint_url_env(monkeypatch):
    """Allows setting endpoint_url from env variable
    until upstream boto3 PR is merged.
    https://github.com/boto/boto3/pull/2746
    """
    s3_url = "https://s3.amazonaws.com"
    localstack_url = "http://localhost:4566"

    s3_client = S3Client()
    assert s3_client.client.meta.endpoint_url == s3_url

    monkeypatch.setenv("AWS_ENDPOINT_URL", localstack_url)
    s3_client_custom_endpoint = S3Client()
    assert s3_client_custom_endpoint.client.meta.endpoint_url == localstack_url


def test_as_url_local(monkeypatch):
    path = S3Path("s3://arxiv/pdf")
    public_url = path.as_url()
    assert public_url == "https://arxiv.s3.amazonaws.com/pdf"

    localstack_url = "http://localhost:4566"
    monkeypatch.setenv("AWS_ENDPOINT_URL", localstack_url)
    s3_client_custom_endpoint = S3Client()

    path = S3Path("s3://arxiv/pdf", client=s3_client_custom_endpoint)
    public_url = path.as_url()
    assert public_url == f"{localstack_url}/arxiv/pdf"


def test_as_url_presign(s3_rig):
    p: S3Path = s3_rig.create_cloud_path("dir_0/file0_0.txt")
    expire_seconds = 3600
    expire_timestamp = int(time.time()) + expire_seconds
    presigned_url = p.as_url(presign=True, expire_seconds=expire_seconds)
    parts = urlparse(presigned_url)
    query_params = parse_qs(parts.query)

    assert parts.path.endswith("file0_0.txt")

    # v4 presigned URL (version depends on region and config)
    # https://docs.aws.amazon.com/AmazonS3/latest/API/sigv4-query-string-auth.html
    if "X-Amz-Expires" in query_params:
        assert query_params["X-Amz-Expires"] == [str(expire_seconds)]
        assert "X-Amz-Algorithm" in query_params
        assert "X-Amz-Credential" in query_params
        assert "X-Amz-Date" in query_params
        assert "X-Amz-SignedHeaders" in query_params
        assert "X-Amz-Signature" in query_params
    elif "Expires" in query_params:
        assert query_params["Expires"] == [str(expire_timestamp)]
        assert "AWSAccessKeyId" in query_params
        assert "Signature" in query_params
    else:
        assert False, "Unknown presigned URL format"


_MRAP_ARN = "arn:aws:s3::123456789012:accesspoint/my-mrap.mrap"


def test_mrap_bucket_and_key():
    """MRAP paths return the full ARN as bucket and the path suffix as key."""
    # MRAP path without key
    p = S3Path(f"s3://{_MRAP_ARN}")
    assert p.bucket == _MRAP_ARN
    assert p.key == ""

    # MRAP path with trailing slash
    p2 = S3Path(f"s3://{_MRAP_ARN}/")
    assert p2.bucket == _MRAP_ARN
    assert p2.key == ""

    # MRAP path with a single key segment
    p3 = S3Path(f"s3://{_MRAP_ARN}/file.txt")
    assert p3.bucket == _MRAP_ARN
    assert p3.key == "file.txt"

    # MRAP path with a nested key
    p4 = S3Path(f"s3://{_MRAP_ARN}/folder/sub/file.txt")
    assert p4.bucket == _MRAP_ARN
    assert p4.key == "folder/sub/file.txt"

    # Regular S3 path is unaffected
    p5 = S3Path("s3://my-bucket/folder/file.txt")
    assert p5.bucket == "my-bucket"
    assert p5.key == "folder/file.txt"

    # ARN-like strings that are NOT valid MRAPs fall back to normal bucket parsing
    # (wrong account ID length, missing .mrap suffix)
    p6 = S3Path("s3://arn:aws:s3::12345:accesspoint/x.mrap/key")
    assert p6.bucket == "arn:aws:s3::12345:accesspoint"  # treated as normal bucket

    p7 = S3Path("s3://arn:aws:s3::123456789012:accesspoint/notmrap/key")
    assert p7.bucket == "arn:aws:s3::123456789012:accesspoint"  # treated as normal bucket


def test_mrap_path_manipulation():
    """MRAP paths support standard path manipulation operations."""
    base = S3Path(f"s3://{_MRAP_ARN}")

    # Joining via /
    child = base / "folder" / "file.txt"
    assert str(child) == f"s3://{_MRAP_ARN}/folder/file.txt"
    assert child.bucket == _MRAP_ARN
    assert child.key == "folder/file.txt"

    # name, stem, suffix
    assert child.name == "file.txt"
    assert child.stem == "file"
    assert child.suffix == ".txt"

    # parent preserves the MRAP ARN as bucket
    parent = child.parent
    assert str(parent) == f"s3://{_MRAP_ARN}/folder"
    assert parent.bucket == _MRAP_ARN
    assert parent.key == "folder"

    # with_name and with_suffix
    assert str(child.with_name("other.csv")) == f"s3://{_MRAP_ARN}/folder/other.csv"
    assert str(child.with_suffix(".csv")) == f"s3://{_MRAP_ARN}/folder/file.csv"

    # str / repr round-trip
    url = f"s3://{_MRAP_ARN}/folder/file.txt"
    assert str(S3Path(url)) == url
    assert repr(S3Path(url)) == f"S3Path('{url}')"


def test_mrap_file_operations(s3_rig):
    """MRAP paths work end-to-end with the mock S3 backend (or a real MRAP in live mode)."""
    if s3_rig.live_server:
        mrap_arn = os.getenv("LIVE_S3_MRAP_ARN")
        if not mrap_arn:
            pytest.skip(
                "LIVE_S3_MRAP_ARN is not set; set it to the ARN of an MRAP "
                "fronting LIVE_S3_BUCKET to run this test live."
            )
    else:
        mrap_arn = _MRAP_ARN

    client = s3_rig.client_class()
    base = f"s3://{mrap_arn}/{s3_rig.test_dir}"

    # seeded file from test assets
    existing = client.CloudPath(f"{base}/dir_0/file0_0.txt")
    assert existing.exists()
    assert existing.is_file()
    assert not existing.is_dir()
    assert client.CloudPath(f"{base}/dir_0").is_dir()

    # iterdir on the test_dir level: expects dir_0 and dir_1
    top_level = list(client.CloudPath(base).iterdir())
    assert len(top_level) == 2
    assert all(p.is_dir() for p in top_level)
    assert {p.name for p in top_level} == {"dir_0", "dir_1"}

    # iterdir on dir_0: expects 3 files
    dir0_contents = list(client.CloudPath(f"{base}/dir_0").iterdir())
    assert len(dir0_contents) == 3
    assert all(p.is_file() for p in dir0_contents)

    # write / read / delete
    new_file = client.CloudPath(f"{base}/mrap_write_test.txt")
    assert not new_file.exists()
    new_file.write_text("hello from mrap")
    assert new_file.exists()
    assert new_file.read_text() == "hello from mrap"
    assert new_file.bucket == mrap_arn
    new_file.unlink()
    assert not new_file.exists()


def test_mrap_local_path_windows_encoding(monkeypatch, s3_rig):
    """On Windows, colons in MRAP ARNs must be percent-encoded in the local cache path."""
    import cloudpathlib.s3.s3path as s3path_module

    monkeypatch.setattr(s3path_module.sys, "platform", "win32")
    client = s3_rig.client_class()
    p = client.CloudPath(f"s3://{_MRAP_ARN}/some/key.txt")
    # strip drive (e.g. "C:") since it legitimately contains a colon on Windows
    local_no_drive = str(p._local)[len(p._local.drive) :]
    assert ":" not in local_no_drive, f"Colon found in local path on simulated Windows: {p._local}"
    assert "%3A" in local_no_drive


def _head_object_without_get(client):
    """Mimic S3 without s3:GetObject: HeadObject is a 404 for a missing key and a 403 otherwise."""
    real_head_object = client.client.head_object

    def head_object(Bucket, Key, **kwargs):
        # raises the mock's own 404 if the key is missing, as S3 does with s3:ListBucket
        real_head_object(Bucket=Bucket, Key=Key, **kwargs)
        raise botocore.exceptions.ClientError(
            {
                "Error": {"Code": "403", "Message": "Forbidden"},
                "ResponseMetadata": {"HTTPStatusCode": 403},
            },
            "HeadObject",
        )

    return patch.object(client.client, "head_object", side_effect=head_object)


@pytest.mark.parametrize("mode", ["w", "a", "x"])
def test_open_write_without_get_object_permission(s3_rig, mode):
    """Writing a new key works when the caller has s3:PutObject and s3:ListBucket but not s3:GetObject."""
    p = s3_rig.create_cloud_path("dir_0/new_write_only_file.txt")
    with _head_object_without_get(p.client):
        with p.open(mode) as f:
            f.write("written without read permission")

    # the write landed in the mock bucket even though the caller could not read it back
    assert p.client.client.root.joinpath(p.key).read_text() == "written without read permission"


def test_overwrite_without_get_object_permission(s3_rig):
    """Overwriting an existing key works when the caller has s3:PutObject and s3:ListBucket but not s3:GetObject."""
    p = s3_rig.create_cloud_path("dir_0/file0_0.txt")

    # the key exists, so HeadObject (which needs s3:GetObject) is denied with a 403
    access_denied = botocore.exceptions.ClientError(
        {
            "Error": {"Code": "403", "Message": "Forbidden"},
            "ResponseMetadata": {"HTTPStatusCode": 403},
        },
        "HeadObject",
    )

    with patch.object(p.client.client, "head_object", side_effect=access_denied):
        with p.open("w") as f:
            f.write("overwritten without read permission")

    # read the mock bucket's file directly because read_text() would hit the 403 as well
    assert (
        p.client.client.root.joinpath(p.key).read_text() == "overwritten without read permission"
    )


@pytest.mark.parametrize(
    "cache_mode, mode",
    [(None, mode) for mode in ("a", "ab", "a+", "x", "xb", "x+")]
    + [(FileCacheMode.streaming, mode) for mode in ("x", "xb")],
)
def test_append_and_create_keep_existing_key_without_get_object_permission(
    s3_rig, cache_mode, mode
):
    """Append and exclusive create must fail, not overwrite a key the caller cannot read."""
    p = s3_rig.create_cloud_path("dir_0/file0_0.txt")
    stored = p.client.client.root.joinpath(p.key)
    stored.write_bytes(b"original")
    if cache_mode is not None:
        p.client.file_cache_mode = cache_mode

    with _head_object_without_get(p.client):
        with pytest.raises((botocore.exceptions.ClientError, CloudPathException)):
            with p.open(mode) as f:
                f.write(b"new" if "b" in mode else "new")

    assert stored.read_bytes() == b"original"


def test_streaming_create_keeps_key_made_while_open_without_get_object_permission(s3_rig):
    """Streaming exclusive create must not overwrite a key that appears before the stream closes."""
    p = s3_rig.create_cloud_path("dir_0/created_while_open.txt")
    stored = p.client.client.root.joinpath(p.key)
    p.client.file_cache_mode = FileCacheMode.streaming

    with _head_object_without_get(p.client):
        with pytest.raises(NoStatPermissionError):
            with p.open("x") as f:
                f.write("new")

                # another writer gets there first, after the check made by open()
                stored.parent.mkdir(parents=True, exist_ok=True)
                stored.write_bytes(b"original")

    assert stored.read_bytes() == b"original"
