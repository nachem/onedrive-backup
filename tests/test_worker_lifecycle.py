"""Offline regression tests for backup worker shutdown."""

import io
import json
import threading
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from onedrive_backup.sync.backup_manager import (
    BackupManager,
    FileQueueManager,
    _SENTINEL,
)


def test_worker_keeps_polling_until_late_file_and_sentinel():
    manager = BackupManager.__new__(BackupManager)
    manager._check_s3_file_exists = Mock(return_value=False)
    queue_manager = Mock()
    queue_manager.should_stop.return_value = False
    queue_manager.get_next_file.side_effect = [
        None,
        None,
        {'name': 'late-file', 'size': 7},
        _SENTINEL,
    ]

    manager._parallel_upload_worker(
        queue_manager, SimpleNamespace(), SimpleNamespace(dry_run=True), 0
    )

    assert queue_manager.get_next_file.call_count == 4
    queue_manager.update_stats.assert_called_once_with(
        uploaded=True, bytes_transferred=7, file_info={'name': 'late-file', 'size': 7}
    )


def test_idle_worker_honors_stop_request():
    manager = BackupManager.__new__(BackupManager)
    queue_manager = Mock()
    queue_manager.should_stop.side_effect = [False, True]
    queue_manager.get_next_file.return_value = None

    manager._parallel_upload_worker(
        queue_manager, SimpleNamespace(), SimpleNamespace(), 0
    )

    assert queue_manager.should_stop.call_count == 2
    queue_manager.get_next_file.assert_called_once()
    queue_manager.update_stats.assert_not_called()


def test_slow_producer_can_enqueue_more_than_queue_capacity(monkeypatch):
    manager = BackupManager.__new__(BackupManager)
    manager._check_s3_file_exists = Mock(return_value=False)
    queue_manager = FileQueueManager(max_workers=1)
    idle_poll = threading.Event()
    get_next_file = queue_manager.get_next_file

    def poll(timeout=None):
        item = get_next_file(timeout=0.01)
        if item is None:
            idle_poll.set()
        return item

    monkeypatch.setattr(queue_manager, 'get_next_file', poll)
    worker = threading.Thread(
        target=manager._parallel_upload_worker,
        args=(queue_manager, SimpleNamespace(), SimpleNamespace(dry_run=True), 0),
    )
    worker.start()
    try:
        assert idle_poll.wait(timeout=2)
        for index in range(queue_manager.file_queue.maxsize + 1):
            assert queue_manager.add_file(
                {'name': f'file-{index}', 'size': 1}, timeout=0.2
            )
        queue_manager.file_queue.put(_SENTINEL, timeout=2)
        worker.join(timeout=2)
        assert not worker.is_alive()
        assert queue_manager.get_stats()['files_uploaded'] == 3
    finally:
        queue_manager.stop()
        worker.join(timeout=2)


def test_producer_failure_still_signals_workers(monkeypatch):
    manager = BackupManager.__new__(BackupManager)
    manager.microsoft_auth = Mock()
    manager.microsoft_auth.get_access_token.return_value = 'test-token'
    manager.max_parallel_workers = 1
    manager._get_delta_token = Mock(return_value=None)
    manager._save_delta_token = Mock()
    manager._parallel_upload_worker = Mock()
    queue_manager = Mock()
    monkeypatch.setattr(
        'onedrive_backup.sync.backup_manager.FileQueueManager',
        Mock(return_value=queue_manager),
    )
    stream_files = Mock(side_effect=RuntimeError('scanner failed'))

    result = manager._process_items_with_delta(
        [{'id': 'test-id', 'name': 'test-item'}],
        SimpleNamespace(name='test-source'),
        SimpleNamespace(),
        SimpleNamespace(dry_run=True),
        stream_files,
    )

    queue_manager.signal_done.assert_called_once_with()
    manager._save_delta_token.assert_not_called()
    assert result['errors'] == ['Error processing test-item: scanner failed']


@pytest.mark.parametrize('upload_error,dry_run', [(False, False), (True, False), (False, True)])
def test_checkpoint_waits_for_workers_and_rejects_untracked_errors(upload_error, dry_run):
    manager = BackupManager.__new__(BackupManager)
    manager.microsoft_auth = Mock()
    manager.max_parallel_workers = 1
    manager._get_delta_token = Mock(return_value=None)
    worker_finished = threading.Event()

    def worker(queue_manager, *args):
        assert queue_manager.get_next_file(timeout=2) is _SENTINEL
        if upload_error:
            queue_manager.update_stats(error='upload failed')
        worker_finished.set()

    manager._parallel_upload_worker = worker

    def save_checkpoint(*args, **kwargs):
        assert worker_finished.is_set(), 'Checkpoint saved before uploads completed'
        assert kwargs['backup_timestamp'].endswith('Z')

    manager._save_delta_token = Mock(side_effect=save_checkpoint)
    result = manager._process_items_with_delta(
        [{'id': 'id', 'name': 'item'}],
        SimpleNamespace(name='source'),
        SimpleNamespace(),
        SimpleNamespace(dry_run=dry_run),
        lambda *args: iter([{'_delta_token': 'new-checkpoint'}]),
    )

    if upload_error or dry_run:
        manager._save_delta_token.assert_not_called()
    else:
        manager._save_delta_token.assert_called_once()
        assert not result['errors']


def retry_manager(checkpoint=None):
    manager = BackupManager.__new__(BackupManager)
    manager.microsoft_auth = Mock()
    manager.microsoft_auth.get_access_token.return_value = 'test-token'
    manager.max_parallel_workers = 1
    manager._get_delta_token = Mock(return_value=checkpoint)
    manager._save_delta_token = Mock()
    manager._check_s3_file_exists = Mock(return_value=False)
    manager._stream_upload_file = Mock(return_value={'success': True})
    return manager


def test_failed_file_does_not_prevent_incremental_checkpoint_or_get_forgotten():
    failed = {
        'id': 'blocked-id',
        'name': 'blocked.dbx',
        'path': 'user/archive/blocked.dbx',
        'path_prefix': 'user',
        '@microsoft.graph.downloadUrl': 'https://download.example.test/expired',
    }
    changed = {
        **failed, 'id': 'changed-id', 'name': 'changed.txt',
        'path': 'user/changed.txt',
    }
    manager = retry_manager({'delta_token': 'old-token', 'failed_files': []})
    manager._stream_upload_file.return_value = {
        'success': False, 'error': 'Failed to download: HTTP 403',
    }
    source = SimpleNamespace(name='source', type='onedrive_personal')
    item = {'id': 'user-id', 'name': 'user'}
    result = manager._process_items_with_delta(
        [item], source, SimpleNamespace(), SimpleNamespace(dry_run=False),
        lambda *args: iter([failed, {'_delta_token': 'new-token'}]),
    )

    assert len(result['errors']) == 1
    manager._save_delta_token.assert_called_once()
    pending = manager._save_delta_token.call_args.kwargs['failed_files']
    assert pending == [{
        'id': 'blocked-id', 'path': 'user/archive/blocked.dbx',
        'path_prefix': 'user',
    }]
    assert '@microsoft.graph.downloadUrl' not in pending[0]

    manager._get_delta_token.return_value = {
        'delta_token': 'new-token', 'failed_files': pending,
    }
    manager._get_failed_file = Mock(return_value={
        **failed, '@microsoft.graph.downloadUrl': 'https://download.example.test/fresh',
    })
    manager._stream_upload_file.reset_mock()
    manager._stream_upload_file.return_value = {'success': True}
    stream = Mock(side_effect=lambda *args: iter([
        changed, {'_delta_token': 'next-token'},
    ]))
    result = manager._process_items_with_delta(
        [item], source, SimpleNamespace(), SimpleNamespace(dry_run=False), stream,
    )

    assert stream.call_args.args[2] == 'new-token'
    assert not result['errors']
    uploaded_ids = {
        call.args[0]['id'] for call in manager._stream_upload_file.call_args_list
    }
    assert uploaded_ids == {'changed-id', 'blocked-id'}
    assert manager._stream_upload_file.call_count == 2
    manager._get_failed_file.assert_called_once()
    assert manager._save_delta_token.call_args.args[2] == 'next-token'
    assert manager._save_delta_token.call_args.kwargs['failed_files'] == []


def test_changed_failed_file_is_not_queued_again_from_retry_list():
    pending = {'id': 'id', 'path': 'user/old.txt', 'path_prefix': 'user'}
    manager = retry_manager({'delta_token': 'saved', 'failed_files': [pending]})
    manager._get_failed_file = Mock()
    changed = {
        'id': 'id', 'name': 'renamed.txt', 'path': 'user/renamed.txt',
        'path_prefix': 'user', '@microsoft.graph.downloadUrl': 'https://download.test/new',
    }
    result = manager._process_items_with_delta(
        [{'id': 'user-id', 'name': 'user'}],
        SimpleNamespace(name='source', type='onedrive_personal'),
        SimpleNamespace(), SimpleNamespace(dry_run=False),
        lambda *args: iter([changed, {'_delta_token': 'new-token'}]),
    )

    assert not result['errors']
    manager._get_failed_file.assert_not_called()
    manager._stream_upload_file.assert_called_once()
    assert manager._stream_upload_file.call_args.args[0]['path'] == 'user/renamed.txt'
    assert manager._save_delta_token.call_args.kwargs['failed_files'] == []


@pytest.mark.parametrize('status', [200, 404, 503])
def test_pending_retry_refreshes_metadata_and_survives_lookup_failure(monkeypatch, status):
    pending = {'id': 'file-id', 'path': 'user/old.txt', 'path_prefix': 'user'}
    manager = retry_manager({'delta_token': 'saved', 'failed_files': [pending]})
    response = SimpleNamespace(status_code=status, json=lambda: {
        'id': 'file-id', 'name': 'renamed.txt',
        'file': {'mimeType': 'text/plain'},
        'parentReference': {'path': '/drive/root:/moved'},
        '@microsoft.graph.downloadUrl': 'https://download.test/fresh',
    })
    get = Mock(return_value=response)
    monkeypatch.setattr('requests.get', get)
    result = manager._process_items_with_delta(
        [{'id': 'user-id', 'name': 'user'}],
        SimpleNamespace(name='source', type='onedrive_personal'),
        SimpleNamespace(), SimpleNamespace(dry_run=False),
        lambda *args: iter([{'_delta_token': 'new-token'}]),
    )

    get.assert_called_once()
    assert get.call_args.args[0].endswith('/users/user-id/drive/items/file-id')
    assert manager._save_delta_token.call_args.args[2] == 'new-token'
    if status == 503:
        assert result['errors']
        assert manager._save_delta_token.call_args.kwargs['failed_files'] == [pending]
        manager._stream_upload_file.assert_not_called()
    else:
        assert not result['errors']
        assert manager._save_delta_token.call_args.kwargs['failed_files'] == []
        if status == 200:
            uploaded = manager._stream_upload_file.call_args.args[0]
            assert uploaded['path'] == 'user/moved/renamed.txt'
            assert uploaded['@microsoft.graph.downloadUrl'] == 'https://download.test/fresh'
        else:
            manager._stream_upload_file.assert_not_called()


def test_duplicate_success_cannot_erase_a_failure_in_the_same_scan():
    queue_manager = FileQueueManager(max_workers=1)
    file_info = {'id': 'id', 'path': 'user/file.txt', 'path_prefix': 'user'}
    queue_manager.update_stats(error='upload failed', file_info=file_info)
    queue_manager.update_stats(uploaded=True, file_info=file_info)

    assert queue_manager.get_stats()['failed_files'] == [file_info]


def test_delta_token_and_pending_files_round_trip_in_one_s3_object():
    manager = BackupManager.__new__(BackupManager)
    manager.aws_auth = Mock()
    s3 = manager.aws_auth.get_s3_client.return_value
    s3.exceptions.NoSuchKey = FileNotFoundError
    pending = [{'id': 'id', 'path': 'user/file.txt', 'path_prefix': 'user'}]
    destination = SimpleNamespace(type='aws_s3', prefix='backups/', bucket='test-bucket')
    manager._save_delta_token(
        'source', 'user-id', 'new-token', destination, failed_files=pending,
    )
    saved = s3.put_object.call_args.kwargs
    assert json.loads(saved['Body'])['failed_files'] == pending
    s3.get_object.return_value = {'Body': io.BytesIO(saved['Body'])}

    loaded = manager._get_delta_token('source', 'user-id', destination)
    assert loaded['delta_token'] == 'new-token'
    assert loaded['failed_files'] == pending


def test_checkpoint_write_failure_reports_error_and_does_not_claim_success():
    manager = retry_manager({'delta_token': 'old-token', 'failed_files': []})
    manager._save_delta_token.side_effect = RuntimeError('S3 write failed')
    result = manager._process_items_with_delta(
        [{'id': 'id', 'name': 'item'}],
        SimpleNamespace(name='source'), SimpleNamespace(),
        SimpleNamespace(dry_run=False),
        lambda *args: iter([{'_delta_token': 'new-token'}]),
    )

    assert result['errors'] == ['Error processing item: S3 write failed']


def test_dry_run_does_not_discard_pending_retries():
    pending = {'id': 'id', 'path': 'user/file.txt', 'path_prefix': 'user'}
    checkpoint = {'delta_token': 'old-token', 'failed_files': [pending]}
    manager = retry_manager(checkpoint)
    manager._get_failed_file = Mock(return_value={
        **pending, 'name': 'file.txt', '@microsoft.graph.downloadUrl': 'https://download.test/file',
    })
    manager._process_items_with_delta(
        [{'id': 'user-id', 'name': 'user'}],
        SimpleNamespace(name='source', type='onedrive_personal'),
        SimpleNamespace(), SimpleNamespace(dry_run=True),
        lambda *args: iter([{'_delta_token': 'new-token'}]),
    )

    manager._save_delta_token.assert_not_called()
    manager._stream_upload_file.assert_not_called()
    assert checkpoint['failed_files'] == [pending]


@pytest.mark.parametrize('read_error', [False, True])
def test_checkpoint_read_failure_does_not_silently_discard_retries(read_error):
    manager = BackupManager.__new__(BackupManager)
    manager.aws_auth = Mock()
    s3 = manager.aws_auth.get_s3_client.return_value
    s3.exceptions.NoSuchKey = FileNotFoundError
    if read_error:
        s3.get_object.side_effect = PermissionError('access denied')
    else:
        s3.get_object.return_value = {'Body': io.BytesIO(json.dumps({
            'delta_token': 'saved-token', 'failed_files': [{'path': 'missing-id.txt'}],
        }).encode())}

    with pytest.raises((PermissionError, ValueError)):
        manager._get_delta_token(
            'source', 'user-id',
            SimpleNamespace(type='aws_s3', prefix='backups/', bucket='test-bucket'),
        )
