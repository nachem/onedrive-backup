"""Offline tests for explicit backup failure reporting."""

from unittest.mock import Mock

import pytest
from click.testing import CliRunner

from onedrive_backup import cli as cli_module
from onedrive_backup.sync.backup_manager import BackupManager


@pytest.mark.parametrize('file_error', [False, True])
def test_backup_cli_reports_file_errors_without_crashing_formatter(
    monkeypatch, tmp_path, file_error,
):
    config = tmp_path / 'config.yaml'
    config.write_text('', encoding='utf-8')
    result = {
        'job_name': 'test-job', 'status': 'failed' if file_error else 'completed',
        'files_processed': 1, 'files_uploaded': 0 if file_error else 1,
        'files_skipped': 0, 'errors': ['Upload blocked for [archive].dbx'] if file_error else [],
    }
    manager = Mock()
    manager.config.get_enabled_jobs.return_value = [Mock()]
    manager.run_all_jobs.return_value = [result]
    manager.get_backup_summary.side_effect = lambda results: BackupManager.get_backup_summary(
        manager, results,
    )
    monkeypatch.setattr(cli_module.BackupConfig, 'from_yaml', Mock())
    monkeypatch.setattr(cli_module.CredentialsConfig, 'read_credentials', Mock())
    monkeypatch.setattr(cli_module, 'BackupManager', Mock(return_value=manager))

    invocation = CliRunner().invoke(cli_module.cli, ['backup', '--config', str(config)])

    assert invocation.exit_code == (1 if file_error else 0), invocation.output
    assert 'unexpected keyword argument' not in invocation.output
    if file_error:
        assert 'Upload blocked for [archive].dbx' in invocation.output
        assert 'Backup completed with errors' in invocation.output


def test_job_with_a_file_failure_is_not_reported_as_successful():
    manager = BackupManager.__new__(BackupManager)
    manager.config = Mock()
    manager.config.get_source_by_name.return_value.name = 'source'
    manager._process_source = Mock(return_value={
        'files_processed': 1, 'files_uploaded': 0, 'files_skipped': 0,
        'bytes_transferred': 0, 'errors': ['Upload blocked'],
    })
    job = Mock(name='test-job')
    job.sources = ['source']

    result = manager.run_backup_job(job)

    assert result['status'] == 'failed'
    summary = manager.get_backup_summary([result])
    assert summary['successful_jobs'] == 0
    assert summary['failed_jobs'] == 1
