"""Several workers on one database. Threads need committed rows and row
locks, so this runs on PostgreSQL only:

    BQ_TEST_POSTGRES=postgres://user:pass@localhost/postgres pytest
"""

import threading
import time

import pytest
from django.db import connection, connections
from django.tasks import task_backends

from tests import tasks

pytestmark = [
    pytest.mark.django_db(transaction=True),
    pytest.mark.skipif(
        connection.vendor == 'sqlite', reason='needs PostgreSQL (BQ_TEST_POSTGRES)'
    ),
]


def in_threads(count, target):
    errors = []

    def wrapped(number):
        try:
            target(number)
        except Exception as error:
            errors.append(error)
        finally:
            connections.close_all()

    threads = [threading.Thread(target=wrapped, args=(n,)) for n in range(count)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    assert errors == []


def test_a_job_is_reserved_by_one_worker_only():
    for number in range(40):
        tasks.add.enqueue(number, 0)

    taken = []

    def work(number):
        backend = task_backends['default']
        while record := backend.reserve(['*'], f'w{number}'):
            taken.append(record.id)

    in_threads(8, work)
    assert len(taken) == 40
    assert len(set(taken)) == 40


def test_concurrent_unique_enqueues_queue_one_job():
    ids = []
    in_threads(8, lambda number: ids.append(tasks.unique_job.enqueue(1).id))
    assert len(set(ids)) == 1
    assert task_backends['default'].stats()['ready'] == 1


def test_a_schedule_slot_is_claimed_once():
    from django.utils import timezone

    now = timezone.now().replace(second=0, microsecond=0)
    wins = []

    def claim(number):
        if task_backends['default'].schedule_claim('entry', now, now):
            wins.append(number)

    in_threads(8, claim)
    assert len(wins) == 1


def test_an_idle_worker_wakes_up_when_a_job_is_queued():
    from django.db import transaction

    backend = task_backends['default']
    stop = threading.Event()
    waited = []

    def wait(number):
        started = time.monotonic()
        backend.wait_for_job(10, stop)
        waited.append(time.monotonic() - started)

    waiter = threading.Thread(target=lambda: _closing(wait, 0))
    waiter.start()
    time.sleep(0.5)

    # a rolled back enqueue wakes nobody
    try:
        with transaction.atomic():
            tasks.add.enqueue(1, 1)
            raise RuntimeError
    except RuntimeError:
        pass
    time.sleep(0.5)
    assert waited == []

    tasks.add.enqueue(1, 2)  # committed: wakes the worker
    waiter.join(timeout=5)
    assert len(waited) == 1 and waited[0] < 3


def _closing(target, number):
    try:
        target(number)
    finally:
        connections.close_all()


def test_the_next_job_query_uses_an_index():
    """With a backlog, finding the next job must not sort every ready row."""
    from datetime import timedelta

    from django.utils import timezone

    from b_queue.models import Job

    now = timezone.now()
    Job.objects.bulk_create(
        Job(
            task_path='tests.tasks.add',
            queue_name=f'q{number % 3}',
            priority=number % 5,
            enqueued_at=now,
            available_at=now - timedelta(seconds=number),
            status='SUCCESSFUL' if number % 2 else 'READY',
        )
        for number in range(20000)
    )
    with connection.cursor() as cursor:
        cursor.execute('ANALYZE b_queue_job')

    backend = task_backends['default']
    for queue in ('*', 'q1'):
        ready = backend.jobs.filter(status='READY', available_at__lte=now)
        if queue != '*':
            ready = ready.filter(queue_name=queue)
        query = ready.order_by('-priority', 'available_at', 'enqueued_at')[:1]
        plan = query.explain()
        assert 'b_queue_job_' in plan and 'Sort' not in plan, plan
