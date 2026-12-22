"""Raw files land in Azure Blob Storage before the pipeline reads them.

    python -m lakehouse.landing up   --folder data/raw
    python -m lakehouse.landing down --folder data/landed

The connection string comes from AZURE_STORAGE_CONNECTION_STRING and is never
written to a file or a log. It works the same with a real storage account or
with Azurite, Microsoft's local emulator, which is what the tests use.
"""

import argparse
import hashlib
import os
from pathlib import Path

from azure.core.exceptions import ResourceExistsError
from azure.storage.blob import BlobServiceClient, ContainerClient, ContentSettings

CONTAINER = "raw-claims"


class ChangedFileError(Exception):
    """A raw file already landed with different content."""


def md5(data: bytes) -> bytearray:
    return bytearray(hashlib.md5(data).digest())


def connect(container: str = CONTAINER) -> ContainerClient:
    client = BlobServiceClient.from_connection_string(
        os.environ["AZURE_STORAGE_CONNECTION_STRING"]
    ).get_container_client(container)
    try:
        client.create_container()
    except ResourceExistsError:
        pass
    return client


def upload(client: ContainerClient, folder: Path) -> dict[str, int]:
    """Send every file under `folder`. Raw files are write-once.

    A file that already landed with the same content is skipped, so a re-run is
    safe. One with different content is an error: raw data must not be
    replaced, because it is what every later layer can be rebuilt from.
    """
    landed = {b.name: b.content_settings.content_md5 for b in client.list_blobs()}
    counts = {"uploaded": 0, "skipped": 0}
    for path in sorted(p for p in folder.rglob("*") if p.is_file()):
        name = path.relative_to(folder).as_posix()
        data = path.read_bytes()
        if name in landed:
            if bytes(landed[name] or b"") != bytes(md5(data)):
                raise ChangedFileError(f"{name} already landed with different content")
            counts["skipped"] += 1
            continue
        # overwrite=False also protects against another run landing it first
        client.upload_blob(name, data, overwrite=False, content_settings=ContentSettings(content_md5=md5(data)))
        counts["uploaded"] += 1
    return counts


def download(client: ContainerClient, folder: Path) -> int:
    """Fetch every landed file and check it arrived intact."""
    count = 0
    for blob in client.list_blobs():
        data = client.download_blob(blob.name).readall()
        if bytes(blob.content_settings.content_md5 or b"") != bytes(md5(data)):
            raise ChangedFileError(f"{blob.name} was damaged on the way down")
        path = folder / blob.name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(data)
        count += 1
    return count


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("direction", choices=["up", "down"])
    ap.add_argument("--folder", type=Path, required=True)
    args = ap.parse_args()
    client = connect()
    print(upload(client, args.folder) if args.direction == "up" else {"downloaded": download(client, args.folder)})


if __name__ == "__main__":
    main()
