"""Heartbeats, the watchdog, pruning, waking idle workers, the Redis outbox
and the health check. Tests taking `alias` run once per backend."""

import json
import time
from datetime import timedelta
from io import StringIO

import pytest
from django.core.management import CommandError, call_command
from django.tasks import TaskResultStatus, task_backends
from django.utils import timezone

from b_queue import worker as worker_module
from b_queue.backends import database as database_module
from b_queue.backends import redis as redis_module
from b_queue.record import READY, RUNNING, SUCCESSFUL
from b_queue.worker import EXIT_HUNG, Worker, make_worker_id
from tests import tasks


def later(seconds):
    return timezone.now() + timedelta(seconds=seconds)


# -- heartbeat ----------------------------------------------------------------
def test_a_silent_worker_loses_its_job_long_before_the_timeout(on, backend):
    result = on(tasks.flaky).enqueue()
    record = backend.reserve(['*'], 'killed-worker', heartbeat=True)
    silence = backend.heartbeat_timeout
    assert silence < record.timeout

    assert backend.recover_lost(now=later(silence - 5)) == 0
    assert backend.recover_lost(now=later(silence + 2)) == 1

    result.refresh()
    assert result.status == TaskResultStatus.READY  # tries left: runs again
    assert 'no heartbeat' in result.errors[0].traceback


def test_heartbeats_keep_a_job_alive(on, backend, monkeypatch):
    on(tasks.add).enqueue(1, 2)
    record = backend.reserve(['*'], 'busy-worker', heartbeat=True)
    silence = backend.heartbeat_timeout

    beat_at = later(silence - 10)
    monkeypatch.setattr(timezone, 'now', lambda: beat_at)
    assert backend.beat(record) is True
    monkeypatch.undo()

    # silent for less than HEARTBEAT_TIMEOUT since the last beat: alive
    assert backend.recover_lost(now=beat_at + timedelta(seconds=silence - 5)) == 0
    assert backend.recover_lost(now=beat_at + timedelta(seconds=silence + 2)) == 1


def test_heartbeats_do_not_outlive_the_timeout(on, backend, monkeypatch):
    on(tasks.add).enqueue(1, 2)
    record = backend.reserve(['*'], 'stuck-worker', heartbeat=True)
    beat_at = record.timeout_at - timedelta(seconds=1)
    monkeypatch.setattr(timezone, 'now', lambda: beat_at)
    backend.beat(record)
    monkeypatch.undo()

    after_timeout = record.timeout_at + timedelta(seconds=1)
    assert backend.recover_lost(now=after_timeout) == 1


def test_without_heartbeats_only_the_timeout_counts(on, backend):
    on(tasks.add).enqueue(1, 2)
    record = backend.reserve(['*'], 'quiet-worker')
    assert backend.recover_lost(now=later(backend.heartbeat_timeout + 2)) == 0
    assert backend.recover_lost(now=record.timeout_at + timedelta(seconds=1)) == 1


def test_a_beat_after_the_job_finished_changes_nothing(on, backend):
    result = on(tasks.add).enqueue(1, 2)
    record = backend.reserve(['*'], 'w', heartbeat=True)
    record.status = SUCCESSFUL
    record.finished_at = timezone.now()
    assert backend.save(record)
    assert backend.beat(record) is False
    assert backend.recover_lost(now=later(3600)) == 0
    result.refresh()
    assert result.status == TaskResultStatus.SUCCESSFUL


def test_workers_report_themselves_and_sign_off(alias, backend):
    worker = Worker(backend, heartbeat=True, worker_id='w-1', queues=['high'])
    worker._report()
    [seen] = backend.workers()
    assert seen['id'] == 'w-1' and seen['alive'] and seen['queues'] == ['high']

    old = timezone.now() - timedelta(seconds=backend.heartbeat_timeout + 5)
    backend.worker_seen({**_info('w-2'), 'last_seen_at': old})
    states = {row['id']: row['alive'] for row in backend.workers()}
    assert states == {'w-1': True, 'w-2': False}

    ancient = timezone.now() - timedelta(days=2)
    backend.worker_seen({**_info('w-3'), 'last_seen_at': ancient})
    assert 'w-3' not in {row['id'] for row in backend.workers()}  # forgotten

    backend.worker_gone('w-1')
    assert [row['id'] for row in backend.workers()] == ['w-2']


def test_run_registers_the_worker_only_while_it_runs(on, backend):
    seen = []
    on(tasks.add).enqueue(1, 2)

    worker = Worker(backend, heartbeat=True, stop_when_empty=True)
    original = backend.reserve

    def spy(*args, **kwargs):
        seen.append([row['id'] for row in backend.workers()])
        return original(*args, **kwargs)

    backend.reserve = spy
    try:
        assert worker.run() == 1
    finally:
        del backend.reserve
    assert seen[0] == [worker.worker_id]
    assert backend.workers() == []


def _info(worker_id):
    now = timezone.now()
    return {
        'id': worker_id,
        'hostname': 'host',
        'pid': 1,
        'queues': ['*'],
        'started_at': now,
        'last_seen_at': now,
        'job_id': None,
        'task_path': None,
        'processed': 0,
    }


def test_worker_ids_are_unique():
    assert make_worker_id() != make_worker_id()
    assert len(make_worker_id()) <= 64


# -- watchdog -----------------------------------------------------------------
class Exited(Exception):
    pass


def test_watchdog_hands_a_stuck_job_back_and_ends_the_process(on, backend):
    result = on(tasks.flaky).enqueue()
    worker = Worker(backend, watchdog=True)
    record = backend.reserve(['*'], worker.worker_id)
    exits = []

    def fake_exit(status):
        exits.append(status)
        raise Exited

    worker._exit = fake_exit
    worker._current = record

    worker._deadline = time.monotonic() + 60
    worker._check_deadline()  # not yet
    assert exits == []

    worker._deadline = time.monotonic() - 1
    with pytest.raises(Exited):
        worker._check_deadline()
    assert exits == [EXIT_HUNG]

    result.refresh()
    assert result.status == TaskResultStatus.READY  # retried at once
    assert 'watchdog' in result.errors[0].traceback
    assert record.status == RUNNING  # the stuck thread's copy is untouched


def test_watchdog_releases_the_overlap_lock(on, backend):
    on(tasks.exclusive).enqueue()
    worker = Worker(backend, watchdog=True)
    record = backend.reserve(['*'], worker.worker_id)
    assert backend.acquire_lock(record.overlap_key, record.id, 600)

    worker._exit = lambda status: None
    worker._current, worker._deadline = record, time.monotonic() - 1
    worker._check_deadline()
    assert backend.acquire_lock(record.overlap_key, 'someone-else', 600)


# -- pruning ------------------------------------------------------------------
def test_workers_prune_old_failed_jobs_once_per_period(on, run, backend, monkeypatch):
    on(tasks.boom).enqueue()
    on(tasks.boom).enqueue()
    run()
    assert backend.stats()['failed'] == 2

    # run() pruned already (and took the lock): a failed job a day old stays
    monkeypatch.setattr(backend, 'keep_failed', -3600)  # "older than in 1h"
    Worker(backend).prune()
    assert backend.stats()['failed'] == 2

    backend.release_lock(worker_module.PRUNE_LOCK, 'test-worker')
    Worker(backend).prune()
    assert backend.stats()['failed'] == 0


def test_prune_and_flush_delete_in_batches(on, run, backend, monkeypatch):
    monkeypatch.setattr(database_module, 'BATCH', 2)
    monkeypatch.setattr(redis_module, 'BATCH', 2)
    for _ in range(5):
        on(tasks.boom).enqueue()
    run()
    assert backend.prune_failed(later(3600)) == 5
    assert backend.stats()['failed'] == 0

    for _ in range(3):
        on(tasks.add).delay(hours=1).enqueue(1, 1)
    assert backend.clear() == 3


# -- idle workers -------------------------------------------------------------
def test_idle_wait_doubles_up_to_max_sleep(backend, monkeypatch):
    worker = Worker(backend, sleep=1, max_sleep=5)
    waits = []

    def wait(timeout, stop):
        waits.append(timeout)
        if len(waits) == 5:
            stop.set()

    monkeypatch.setattr(backend, 'wait_for_job', wait)
    monkeypatch.setattr(worker, 'maintain', lambda: None)
    worker.run()
    assert waits == [1, 2, 4, 5, 5]


def test_redis_enqueue_wakes_an_idle_worker(db):
    from tests.conftest import _prepare_redis

    _prepare_redis()
    backend = task_backends['redis']
    task = tasks.add.using(backend='redis')
    wake = backend._key('wake')

    task.delay(hours=1).enqueue(1, 1)
    assert backend.client.llen(wake) == 0  # nothing to run yet: no wake-up

    task.enqueue(1, 2)
    assert backend.client.llen(wake) == 1
    started = time.monotonic()
    backend.wait_for_job(3, stop=_never())
    assert time.monotonic() - started < 1
    assert backend.client.llen(wake) == 0


def _never():
    import threading

    return threading.Event()


# -- Redis: outbox, eviction, client --------------------------------------------
@pytest.fixture
def redis_backend(db):
    from tests.conftest import _prepare_redis

    _prepare_redis()
    return task_backends['redis']


def _redis_down(*args, **kwargs):
    from redis.exceptions import ConnectionError

    raise ConnectionError('Redis is down')


def test_jobs_wait_in_the_outbox_while_redis_is_down(redis_backend, monkeypatch):
    from b_queue.models import OutboxJob
    from b_queue.testing import run_jobs

    task = tasks.add.using(backend='redis')
    monkeypatch.setattr(redis_backend, 'store', _redis_down)
    result = task.enqueue(2, 3)  # no error for the caller
    assert OutboxJob.objects.count() == 1

    # still down: the job stays in the outbox
    with pytest.raises(Exception, match='Redis is down'):
        redis_backend.drain_outbox()
    assert OutboxJob.objects.count() == 1

    monkeypatch.undo()
    assert redis_backend.drain_outbox() == 1
    assert OutboxJob.objects.count() == 0
    assert run_jobs(backend='redis') == 1
    assert redis_backend.get_result(result.id).return_value == 5


def test_outbox_does_not_send_a_job_twice(redis_backend):
    from b_queue.models import OutboxJob

    result = tasks.add.using(backend='redis').enqueue(1, 1)
    record = redis_backend.get_record(result.id)
    # the first attempt reached Redis after all (the reply timed out)
    OutboxJob.objects.create(id=record.id, backend_name='redis', data=record.to_json())
    assert redis_backend.drain_outbox() == 1
    assert redis_backend.stats()['ready'] == 1


def test_only_connection_errors_go_to_the_outbox(redis_backend, monkeypatch):
    def broken(record):
        raise ValueError('a bug')

    monkeypatch.setattr(redis_backend, 'store', broken)
    with pytest.raises(ValueError):
        tasks.add.using(backend='redis').enqueue(1, 1)


def test_a_failed_enqueue_after_commit_is_logged_not_raised(
    redis_backend, monkeypatch, caplog, django_capture_on_commit_callbacks
):
    on_commit = task_backends['redis_on_commit']
    monkeypatch.setattr(on_commit, 'store', _redis_down)
    monkeypatch.setattr(on_commit, 'outbox', False)

    with django_capture_on_commit_callbacks(execute=True):
        tasks.add.using(backend='redis_on_commit').enqueue(1, 2)
    assert 'the job is lost' in caplog.text
    assert '"task_path": "tests.tasks.add"' in caplog.text  # enough to redo it


def test_jobs_evicted_from_redis_are_reported(redis_backend, caplog):
    result = tasks.add.using(backend='redis').enqueue(1, 1)
    redis_backend.client.delete(redis_backend._key('job', result.id))
    assert redis_backend.reserve(['*'], 'w') is None
    assert 'data is gone from Redis' in caplog.text


def test_redis_setup_warnings(redis_backend, monkeypatch):
    client = redis_backend.client
    monkeypatch.setattr(
        client, 'config_get', lambda name: {'maxmemory-policy': 'allkeys-lru'}
    )
    monkeypatch.setattr(client, 'info', lambda section: {'aof_enabled': 0})
    warnings = redis_backend.setup_warnings()
    assert len(warnings) == 2
    assert 'allkeys-lru' in warnings[0] and 'appendonly' in warnings[1]

    monkeypatch.setattr(
        client, 'config_get', lambda name: {'maxmemory-policy': 'noeviction'}
    )
    monkeypatch.setattr(client, 'info', lambda section: {'aof_enabled': 1})
    assert redis_backend.setup_warnings() == []


def test_redis_client_has_timeouts():
    backend = task_backends['redis']
    assert backend.client_options['socket_timeout'] == 10
    assert backend.client_options['socket_connect_timeout'] == 5

    custom = redis_module.RedisBackend(
        'custom', {'OPTIONS': {'CLIENT': {'socket_timeout': 3}}}
    )
    assert custom.client_options['socket_timeout'] == 3


# -- health check -------------------------------------------------------------
def status(*args, **options):
    out = StringIO()
    call_command('queue_status', *args, stdout=out, **options)
    return out.getvalue()


def test_latency_is_how_long_the_oldest_ready_job_waited(on, backend, alias):
    assert backend.stats()['latency'] == 0
    result = on(tasks.add).with_priority(5).enqueue(1, 1)
    assert 0 <= backend.stats()['latency'] < 5

    waited = timezone.now() - timedelta(seconds=100)
    if alias == 'default':
        from b_queue.models import Job

        Job.objects.filter(id=result.id).update(available_at=waited)
    else:
        record = backend.get_record(result.id)
        backend.client.zadd(
            backend._key('queue', 'default'),
            {result.id: backend._ready_score(record, waited)},
        )
    assert 99 <= backend.stats()['latency'] < 110


def test_queue_status_as_a_health_check(db):
    from b_queue.models import Job

    backend = task_backends['default']
    out = json.loads(status(json=True))
    assert out['ready'] == 0 and out['workers'] == 0 and out['latency'] == 0

    with pytest.raises(CommandError, match='0 worker'):
        status(min_workers=1)
    Worker(backend, heartbeat=True, worker_id='web-1')._report()
    assert 'web-1  alive' in status(min_workers=1)

    result = tasks.add.enqueue(1, 1)
    Job.objects.filter(id=result.id).update(available_at=later(-600))
    with pytest.raises(CommandError, match='waited 600s'):
        status(max_latency=60)

    tasks.boom.enqueue()
    Job.objects.filter(status=READY).update(available_at=timezone.now())
    from b_queue.testing import run_jobs

    run_jobs()
    with pytest.raises(CommandError, match='1 failed'):
        status(max_failed=0)
    status(max_failed=1, max_latency=60, min_workers=1)


def test_queue_work_signs_off_when_it_stops(db):
    tasks.add.enqueue(1, 2)
    call_command('queue_work', stop_when_empty=True, quiet=True, max_sleep=2)
    assert tasks.calls == [('add', 1, 2)]
    assert task_backends['default'].workers() == []
