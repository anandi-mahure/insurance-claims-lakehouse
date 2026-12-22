"""Needs a blob store: set AZURE_STORAGE_CONNECTION_STRING, for example to Azurite."""

import os
import uuid

import pytest

pytestmark = pytest.mark.skipif(
    "AZURE_STORAGE_CONNECTION_STRING" not in os.environ, reason="no blob storage to test against"
)


@pytest.fixture()
def client():
    from lakehouse import landing

    client = landing.connect(f"test-{uuid.uuid4().hex[:12]}")
    yield client
    client.delete_container()


@pytest.fixture()
def raw(tmp_path):
    folder = tmp_path / "raw"
    (folder / "claims").mkdir(parents=True)
    (folder / "claims" / "claims_full.json").write_text('{"claim_id": "CL1"}\n')
    (folder / "policies").mkdir()
    (folder / "policies" / "policies_full.csv").write_text("policy_id\nP1\n")
    return folder


def test_files_come_back_unchanged(client, raw, tmp_path):
    from lakehouse import landing

    assert landing.upload(client, raw) == {"uploaded": 2, "skipped": 0}
    assert landing.download(client, tmp_path / "back") == 2
    for path in raw.rglob("*.*"):
        assert (tmp_path / "back" / path.relative_to(raw)).read_bytes() == path.read_bytes()


def test_second_upload_sends_nothing(client, raw):
    from lakehouse import landing

    landing.upload(client, raw)
    assert landing.upload(client, raw) == {"uploaded": 0, "skipped": 2}


def test_a_landed_file_is_never_replaced(client, raw, tmp_path):
    from lakehouse import landing

    landing.upload(client, raw)
    original = (raw / "claims" / "claims_full.json").read_bytes()
    (raw / "claims" / "claims_full.json").write_text('{"claim_id": "CHANGED"}\n')
    with pytest.raises(landing.ChangedFileError):
        landing.upload(client, raw)
    landing.download(client, tmp_path / "back")
    assert (tmp_path / "back" / "claims" / "claims_full.json").read_bytes() == original
