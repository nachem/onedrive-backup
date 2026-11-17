"""Offline tests for bounded-memory downloads and S3 upload retries."""

import tracemalloc
from types import SimpleNamespace
from unittest.mock import Mock, PropertyMock

import pytest
from botocore.exceptions import ClientError

from onedrive_backup.sync.backup_manager import BackupManager


@pytest.mark.parametrize('refresh_credentials', [False, True])
def test_upload_streams_to_disk_and_rewinds_on_credential_refresh(
    monkeypatch, refresh_credentials
):
    manager = BackupManager.__new__(BackupManager)
    manager.aws_auth = Mock()
    response = Mock(status_code=200)
    type(response).content = PropertyMock(
        side_effect=AssertionError('Must not buffer the complete download')
    )
    response.__enter__ = Mock(return_value=response)
    response.__exit__ = Mock(return_value=False)
    chunk = b'x' * (1024 * 1024)
    response.iter_content.side_effect = lambda chunk_size: (chunk for _ in range(64))
    monkeypatch.setattr('requests.get', Mock(return_value=response))
    sizes = []
    streams = []

    def consume_upload(**kwargs):
        stream = kwargs['Fileobj']
        streams.append(stream)
        total = 0
        while block := stream.read(1024 * 1024):
            assert block == chunk
            total += len(block)
        sizes.append(total)
        if refresh_credentials and len(sizes) == 1:
            raise ClientError(
                {'Error': {'Code': 'ExpiredToken', 'Message': 'expired'}},
                'UploadPart',
            )

    manager.aws_auth.get_s3_client.return_value.upload_fileobj.side_effect = consume_upload
    manager.aws_auth.refresh_credentials.return_value.upload_fileobj.side_effect = consume_upload
    tracemalloc.start()
    try:
        result = manager._stream_to_aws_s3(
            'file.bin',
            'https://download.example.test/file',
            64 * len(chunk),
            'application/octet-stream',
            SimpleNamespace(bucket='test-bucket', prefix='backups/'),
        )
        _, peak = tracemalloc.get_traced_memory()
    finally:
        tracemalloc.stop()

    assert result['success'], result
    assert sizes == [64 * len(chunk)] * (2 if refresh_credentials else 1)
    assert all(stream.closed for stream in streams)
    response.iter_content.assert_called_once_with(chunk_size=1024 * 1024)
    assert peak < 8 * 1024 * 1024
