"""Jobs in the project's database.

    TASKS = {'default': {'BACKEND': 'b_queue.backends.DatabaseBackend'}}

The job row is written inside the caller's transaction, so by default a job
becomes visible to the workers exactly when that transaction commits and
disappears with it on rollback.
"""

from __future__ import annotations

import logging
from datetime import timedelta

from django.db import IntegrityError, connections, router, transaction
from django.db.models import Q
from django.tasks.exceptions import TaskResultDoesNotExist
from django.tasks.signals import task_finished
from django.utils import timezone

from b_queue.backends.base import QueueBackend
from b_queue.exceptions import QueueError
from b_queue.record import FAILED, READY, RUNNING, SUCCESSFUL, JobRecord, build_result

logger = logging.getLogger('b_queue')

# PostgreSQL channel that wakes idle workers when a job is queued
CHANNEL = 'b_queue'
# Rows deleted per statement by prune / flush / clear
BATCH = 1000


def to_record(job) -> JobRecord:
    options = job.options
    return JobRecord(
        id=str(job.id),
        task_path=job.task_path,
        queue_name=job.queue_name,
        priority=job.priority,
        args=job.args_kwargs.get('args', []),
        kwargs=job.args_kwargs.get('kwargs', {}),
        backend=job.backend_name,
        enqueued_at=job.enqueued_at,
        available_at=job.available_at,
        tries=options.get('tries', 1),
        backoff=options.get('backoff', []),
        timeout=options.get('timeout', 600),
        status=job.status,
        started_at=job.started_at,
        finished_at=job.finished_at,
        last_attempted_at=job.last_attempted_at,
        timeout_at=job.timeout_at,
        worker_ids=list(job.worker_ids),
        unique_key=job.unique_key,
        unique_until=options.get('unique_until', 'finish'),
        unique_for=options.get('unique_for'),
        overlap_key=options.get('overlap_key'),
        context=job.context,
        schedule=job.schedule,
        return_value=job.return_value,
        errors=list(job.errors),
        token=job.timeout_at,
    )


def state_fields(record: JobRecord) -> dict:
    """The columns that change after a job was queued."""
    return {
        'status': record.status,
        'available_at': record.available_at,
        'started_at': record.started_at,
        'finished_at': record.finished_at,
        'last_attempted_at': record.last_attempted_at,
        'timeout_at': record.timeout_at,
        'worker_ids': record.worker_ids,
        'unique_key': record.unique_key,
        'return_value': record.return_value,
        'errors': record.errors,
    }


class DatabaseBackend(QueueBackend):
    @property
    def db(self) -> str:
        from b_queue.models import Job

        return self.options.get('DATABASE') or router.db_for_write(Job)

    @property
    def jobs(self):
        from b_queue.models import Job

        return Job.objects.using(self.db)

    # -- enqueue / results ------------------------------------------------
    def store(self, record):
        for _ in range(3):
            try:
                # a savepoint: a duplicate key must not break the caller's
                # transaction
                with transaction.atomic(using=self.db):
                    self.jobs.create(
                        id=record.id,
                        task_path=record.task_path,
                        queue_name=record.queue_name,
                        priority=record.priority,
                        backend_name=record.backend,
                        args_kwargs={'args': record.args, 'kwargs': record.kwargs},
                        enqueued_at=record.enqueued_at,
                        context=record.context,
                        schedule=record.schedule,
                        options={
                            'tries': record.tries,
                            'backoff': record.backoff,
                            'timeout': record.timeout,
                            'unique_until': record.unique_until,
                            'unique_for': record.unique_for,
                            'overlap_key': record.overlap_key,
                        },
                        **state_fields(record),
                    )
                    if record.available_at <= timezone.now():
                        self._notify()
                return None
            except IntegrityError:
                if not record.unique_key:
                    raise

            holder = self.jobs.filter(unique_key=record.unique_key).first()
            if holder is None:
                continue  # it finished in between: try again

            holder = to_record(holder)
            if not self.unique_expired(holder, timezone.now()):
                return holder
            self.jobs.filter(id=holder.id).update(unique_key=None)

        raise QueueError(f'Could not queue {record.task_path}: unique key is contended')

    def _postgres(self) -> bool:
        return connections[self.db].vendor == 'postgresql'

    def _notify(self) -> None:
        """Wake the idle workers. Inside a transaction PostgreSQL delivers
        this at commit (and drops it on rollback), exactly when the job
        becomes visible."""
        if self.wake and self._postgres():
            with connections[self.db].cursor() as cursor:
                cursor.execute('SELECT pg_notify(%s, %s)', [CHANNEL, ''])

    def wait_for_job(self, timeout, stop):
        if not (self.wake and self._postgres()):
            return super().wait_for_job(timeout, stop)
        connection = connections[self.db]
        if connection.in_atomic_block:  # a test's transaction
            return super().wait_for_job(timeout, stop)
        try:
            with connection.cursor() as cursor:
                cursor.execute(f'LISTEN {CHANNEL}')
            wait_for_notify(connection.connection, timeout)
        except Exception:
            # e.g. psycopg older than 3.2, or a pooler in transaction mode
            logger.debug('LISTEN failed, polling instead', exc_info=True)
            stop.wait(timeout)

    def get_record(self, job_id):
        from django.core.exceptions import ValidationError

        try:
            job = self.jobs.filter(id=job_id).first()
        except (ValueError, ValidationError):
            job = None
        if job is None:
            raise TaskResultDoesNotExist(job_id)
        return to_record(job)

    # -- worker -----------------------------------------------------------
    def reserve(self, queues, worker_id, now=None, heartbeat=False):
        for queue in queues:
            record = self._reserve(queue, worker_id, now or timezone.now(), heartbeat)
            if record:
                return record
        return None

    def _reserve(self, queue, worker_id, now, heartbeat):
        ready = self.jobs.filter(status=READY, available_at__lte=now)
        if queue != '*':
            ready = ready.filter(queue_name=queue)
        ready = ready.order_by('-priority', 'available_at', 'enqueued_at')

        if connections[self.db].features.has_select_for_update_skip_locked:
            # workers never wait on, or fight over, the same row
            with transaction.atomic(using=self.db):
                return self._claim(
                    ready.select_for_update(skip_locked=True)[:1],
                    worker_id,
                    heartbeat,
                )

        # No row locks (SQLite): no transaction either, so that the claim is
        # one plain UPDATE that waits its turn instead of failing with
        # "database is locked".
        return self._claim(ready[:5], worker_id, heartbeat)

    def _claim(self, candidates, worker_id, heartbeat):
        for job in candidates:
            started = timezone.now()
            record = to_record(job)
            record.status = RUNNING
            record.started_at = record.last_attempted_at = started
            record.timeout_at = started + timedelta(
                seconds=record.timeout + self.lost_grace
            )
            record.worker_ids.append(worker_id)
            if record.unique_until == 'start':
                record.unique_key = None

            # the status check makes the claim atomic even without row locks
            claimed = self.jobs.filter(id=job.id, status=READY).update(
                heartbeat_at=started if heartbeat else None,
                **state_fields(record),
            )
            if claimed:
                record.token = record.timeout_at
                return record
        return None

    def save(self, record):
        if record.status in (FAILED, SUCCESSFUL):
            record.unique_key = None
        updated = self.jobs.filter(
            id=record.id, status=RUNNING, timeout_at=record.token
        ).update(**state_fields(record))
        return bool(updated)

    def beat(self, record):
        return bool(
            self.jobs.filter(
                id=record.id, status=RUNNING, timeout_at=record.token
            ).update(heartbeat_at=timezone.now())
        )

    def recover_lost(self, now=None):
        now = now or timezone.now()
        recovered = 0

        lost = Q(timeout_at__lt=now)
        if self.heartbeat_timeout:
            silent_since = now - timedelta(seconds=self.heartbeat_timeout)
            lost |= Q(heartbeat_at__lt=silent_since)
        for job in self.jobs.filter(lost, status=RUNNING):
            record = to_record(job)
            self.lost_outcome(record, now)
            if not self.save(record):
                continue  # its worker finished it just now
            recovered += 1
            if record.status == FAILED:
                self._send_finished(record)

        return recovered

    def _send_finished(self, record):
        try:
            result = build_result(record)
        except Exception:
            return  # the task's code is gone
        task_finished.send(sender=type(self), task_result=result)

    # -- locks ------------------------------------------------------------
    def acquire_lock(self, key, owner, ttl):
        from b_queue.models import Lock

        locks = Lock.objects.using(self.db)
        now = timezone.now()
        locks.filter(key=key, expires_at__lt=now).delete()
        if locks.filter(key=key).exists():
            # held: answer without a failed INSERT (each one is an error line
            # in the PostgreSQL log)
            return False
        try:
            with transaction.atomic(using=self.db):
                locks.create(
                    key=key, owner=owner, expires_at=now + timedelta(seconds=ttl)
                )
            return True
        except IntegrityError:
            return False

    def release_lock(self, key, owner):
        from b_queue.models import Lock

        Lock.objects.using(self.db).filter(key=key, owner=owner).delete()

    # -- scheduler state --------------------------------------------------
    def schedule_claim(self, name, due, now):
        from b_queue.models import ScheduleRun

        runs = ScheduleRun.objects.using(self.db)
        # one UPDATE (or one INSERT) decides the winner: no locks needed
        if runs.filter(name=name, last_due_at__lt=due).update(
            last_due_at=due, last_run_at=now
        ):
            return True
        if runs.filter(name=name).exists():
            return False
        try:
            with transaction.atomic(using=self.db):
                runs.create(name=name, last_due_at=due, last_run_at=now)
            return True
        except IntegrityError:
            return False

    def schedule_forget(self, keep):
        from b_queue.models import ScheduleRun

        ScheduleRun.objects.using(self.db).exclude(name__in=keep).delete()

    # -- management -------------------------------------------------------
    def failed_jobs(self):
        return [
            to_record(job)
            for job in self.jobs.filter(status=FAILED).order_by('finished_at')
        ]

    def retry_job(self, job_id):
        now = timezone.now()
        return bool(
            self.jobs.filter(id=job_id, status=FAILED).update(
                status=READY,
                available_at=now,
                finished_at=None,
                timeout_at=None,
                worker_ids=[],
            )
        )

    def forget_job(self, job_id):
        return bool(self.jobs.filter(id=job_id, status=FAILED).delete()[0])

    def flush_failed(self):
        return self._delete(self.jobs.filter(status=FAILED))

    def prune(self, before, include_failed=False):
        statuses = [SUCCESSFUL, FAILED] if include_failed else [SUCCESSFUL]
        return self._delete(
            self.jobs.filter(status__in=statuses, finished_at__lt=before)
        )

    def prune_failed(self, before):
        return self._delete(self.jobs.filter(status=FAILED, finished_at__lt=before))

    def clear(self, queue=None):
        ready = self.jobs.filter(status=READY)
        if queue:
            ready = ready.filter(queue_name=queue)
        return self._delete(ready)

    def _delete(self, queryset) -> int:
        """Delete in batches: one huge DELETE holds its locks, and bloats
        the transaction log, for as long as it runs."""
        total = 0
        while True:
            ids = list(queryset.values_list('id', flat=True)[:BATCH])
            if not ids:
                return total
            total += self.jobs.filter(id__in=ids).delete()[0]
            if len(ids) < BATCH:
                return total

    # -- workers ----------------------------------------------------------
    @property
    def _workers(self):
        from b_queue.models import QueueWorker

        return QueueWorker.objects.using(self.db)

    def worker_seen(self, info):
        info = dict(info)
        self._workers.update_or_create(id=info.pop('id'), defaults=info)

    def worker_gone(self, worker_id):
        self._workers.filter(id=worker_id).delete()

    def workers(self):
        now = timezone.now()
        # a worker that was killed never says goodbye: forget it after a day
        self._workers.filter(last_seen_at__lt=now - timedelta(days=1)).delete()
        found = []
        for row in self._workers.order_by('hostname', 'started_at').values():
            row['alive'] = self.is_alive(row['last_seen_at'], now)
            found.append(row)
        return found

    def stats(self):
        from django.db.models import Count, Min

        now = timezone.now()
        waiting = self.jobs.filter(status=READY)
        rows = (
            waiting.filter(available_at__lte=now)
            .values('queue_name')
            .annotate(size=Count('id'), since=Min('available_at'))
            .order_by('queue_name')
        )
        queues, oldest = {}, None
        for row in rows:
            queues[row['queue_name']] = row['size']
            if oldest is None or row['since'] < oldest:
                oldest = row['since']
        return {
            'ready': sum(queues.values()),
            'delayed': waiting.filter(available_at__gt=now).count(),
            'running': self.jobs.filter(status=RUNNING).count(),
            'failed': self.jobs.filter(status=FAILED).count(),
            'queues': queues,
            'latency': max((now - oldest).total_seconds(), 0) if oldest else 0,
        }


def wait_for_notify(raw, timeout: float) -> None:
    """Wait on a LISTENing psycopg connection for one notification."""
    if callable(getattr(raw, 'notifies', None)):  # psycopg 3.2+
        for _ in raw.notifies(timeout=timeout, stop_after=1):
            pass
        return

    import select  # psycopg2

    raw.poll()
    if not raw.notifies:
        select.select([raw], [], [], timeout)
        raw.poll()
    raw.notifies.clear()
