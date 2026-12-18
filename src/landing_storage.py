import hashlib
from pathlib import PurePosixPath

from azure.core.exceptions import ResourceExistsError
from azure.storage.blob import BlobClient


def land_publication(account_url, container, path, content, source_url, credential):
    digest = hashlib.sha256(content).hexdigest()
    metadata = {"sha256": digest, "source_url": source_url}

    with BlobClient(account_url, container, path, credential=credential) as original:
        try:
            original.upload_blob(content, overwrite=False, metadata=metadata)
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

    with BlobClient(account_url, container, revision_path, credential=credential) as revision:
        try:
            revision.upload_blob(content, overwrite=False, metadata=metadata)
            return "Saved revision", revision_path
        except ResourceExistsError:
            existing_bytes = revision.download_blob().readall()
            if hashlib.sha256(existing_bytes).hexdigest() != digest:
                raise ValueError(f"Stored revision failed its hash check: {revision_path}")
            return "Skipped identical revision", revision_path
