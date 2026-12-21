import hashlib
from pathlib import PurePosixPath

from time import sleep

from azure.core.exceptions import ResourceExistsError, ServiceRequestError, ServiceResponseError
from azure.storage.blob import BlobClient


BLOCK_BYTES = 1024 * 1024


def _client(account_url, container, path, credential):
    return BlobClient(
        account_url, container, path, credential=credential,
        max_single_put_size=BLOCK_BYTES, max_block_size=BLOCK_BYTES,
        connection_timeout=90, read_timeout=120, retry_total=2,
    )


def _upload(blob, content, metadata):
    # Retry the same bytes after transport failure. A lost commit response
    # falls through to the caller's existing ResourceExistsError hash check.
    for attempt in range(3):
        try:
            blob.upload_blob(content, overwrite=False, metadata=metadata, max_concurrency=1)
            return
        except (ServiceRequestError, ServiceResponseError) as exc:
            if attempt == 2:
                raise
            delay = 5 * (2 ** attempt)
            print(f"{blob.blob_name}: {type(exc).__name__}, retrying in {delay}s", flush=True)
            sleep(delay)


def land_publication(account_url, container, path, content, source_url, credential):
    digest = hashlib.sha256(content).hexdigest()
    metadata = {"sha256": digest, "source_url": source_url}

    with _client(account_url, container, path, credential) as original:
        try:
            _upload(original, content, metadata)
            return "Uploaded original", path
        except ResourceExistsError:
            stored_digest = original.get_blob_properties().metadata.get("sha256")
            if not stored_digest:
                stored_bytes = original.download_blob().readall()
                stored_digest = hashlib.sha256(stored_bytes).hexdigest()

    if stored_digest == digest:
        return "Skipped identical original", path

    original_path = PurePosixPath(path)
    revision_path = str(
        original_path.parent / "revisions" / digest / original_path.name
    )

    with _client(account_url, container, revision_path, credential) as revision:
        try:
            _upload(revision, content, metadata)
            return "Saved revision", revision_path
        except ResourceExistsError:
            existing_bytes = revision.download_blob().readall()
            if hashlib.sha256(existing_bytes).hexdigest() != digest:
                raise ValueError(f"Stored revision failed its hash check: {revision_path}")
            return "Skipped identical revision", revision_path
