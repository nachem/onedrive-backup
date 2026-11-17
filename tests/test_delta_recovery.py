"""Offline tests for server-side delta recovery."""

from types import SimpleNamespace
from unittest.mock import Mock
from urllib.parse import parse_qs, urlparse

import pytest

from onedrive_backup.sync.backup_manager import BackupManager


def response(status, data=None):
    return SimpleNamespace(status_code=status, json=lambda: data)


@pytest.mark.parametrize('resource_type', ['users', 'drives'])
@pytest.mark.parametrize('timestamp_status', [200, 400, 410])
def test_expired_delta_recovers_without_recursive_scan(
    monkeypatch, resource_type, timestamp_status
):
    manager = BackupManager.__new__(BackupManager)
    manager.microsoft_auth = Mock()
    manager.microsoft_auth.get_access_token.return_value = 'test-token'
    timestamp = '2026-11-16T03:00:00Z'
    calls = []

    def get(url, **kwargs):
        calls.append(url)
        if len(calls) > 4:
            raise AssertionError('Delta recovery must be bounded')
        if url == 'https://graph.microsoft.com/expired':
            return response(410)
        if 'token=' in url:
            assert parse_qs(urlparse(url).query)['token'] == [timestamp]
            if timestamp_status != 200:
                return response(timestamp_status)
        if url == 'https://graph.microsoft.com/next':
            return response(200, {'value': [], '@odata.deltaLink': 'new-checkpoint'})
        return response(200, {
            'value': [{
                'id': 'file-id',
                'name': 'file.txt',
                'file': {'mimeType': 'text/plain'},
                'parentReference': {'path': '/drive/root:/folder'},
            }],
            '@odata.nextLink': 'https://graph.microsoft.com/next',
        })

    monkeypatch.setattr('requests.get', get)
    result = list(manager._stream_delta_files(
        'resource-id', resource_type, {}, path_prefix='source',
        delta_token='https://graph.microsoft.com/expired',
        fallback_timestamp=timestamp,
    ))

    expected_root = 'https://graph.microsoft.com/v1.0/' + resource_type + '/resource-id'
    if resource_type == 'users':
        expected_root += '/drive'
    expected_root += '/root/delta'
    assert calls[1].startswith(expected_root + '?token=')
    if timestamp_status != 200:
        assert calls[2] == expected_root
    assert result[0]['path'] == 'source/folder/file.txt'
    assert result[-1] == {'_delta_token': 'new-checkpoint'}


def test_fresh_delta_expiration_does_not_loop_forever(monkeypatch):
    manager = BackupManager.__new__(BackupManager)
    manager.microsoft_auth = Mock()
    get = Mock(side_effect=[response(410), response(410)])
    monkeypatch.setattr('requests.get', get)

    with pytest.raises(RuntimeError, match='HTTP 410'):
        list(manager._stream_delta_files('id', 'users', {}))
    assert get.call_count == 1


def test_delta_page_failure_is_not_treated_as_success(monkeypatch):
    manager = BackupManager.__new__(BackupManager)
    manager.microsoft_auth = Mock()
    monkeypatch.setattr('requests.get', Mock(return_value=response(503)))

    with pytest.raises(RuntimeError, match='HTTP 503'):
        list(manager._stream_delta_files('id', 'users', {}))
