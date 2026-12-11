"""The worker: takes jobs off the queue and runs them, one at a time.

`manage.py queue_work` wraps this. Run several workers (or --processes N)
for parallelism; they never take the same job.

Next to the loop runs a monitor thread (queue_work turns it on):

- heartbeat: every HEARTBEAT seconds it tells the storage that this worker
  and its job are alive. A job whose heartbeats stop (the process was
  killed: out of memory, SIGKILL on deploy) is recovered after
  HEARTBEAT_TIMEOUT seconds instead of after its whole timeout.
- watchdog: the job's timeout is enforced with SIGALRM, which cannot stop
  code stuck inside a C library. If the job is still running
  HARD_KILL_AFTER seconds past its timeout, the watchdog hands the job back
  to the queue and ends the process; the process manager (or --processes)
  starts a fresh one.
"""

from __future__ import annotations

import json
import logging
import os
import secrets
import signal
import socket
import threading
import time
from contextlib import contextmanager
from dataclasses import replace
from datetime import datetime, timedelta
from traceback import format_exception

from django.db import connections
from django.tasks import TaskContext
from django.tasks.signals import task_finished, task_started
from django.utils import timezone

from b_queue.backends.base import QueueBackend
from b_queue.context import activate
from b_queue.exceptions import Fail, JobTimedOut, Retry
from b_queue.record import (
    FAILED,
    READY,
    RUNNING,
    SUCCESSFUL,
    JobRecord,
    build_result,
    load_task,
)

logger = logging.getLogger('b_queue')

MAINTENANCE_EVERY = 30  # seconds between lost-job checks
PRUNE_EVERY = 60 * 60  # one prune per this many seconds, by one worker
PRUNE_LOCK = 'b_queue:prune'
HARD_KILL_AFTER = 10  # seconds past its timeout before the watchdog acts
EXIT_HUNG = 70  # exit status when the watchdog ends the process


def make_worker_id() -> str:
    """Unique across hosts, processes and restarts."""
    return f'{socket.gethostname()[:40]}-{os.getpid()}-{secrets.token_hex(3)}'


@contextmanager
def time_limit(seconds: float):
    """Raise JobTimedOut inside the block once `seconds` have passed.

    Needs SIGALRM and the main thread (i.e. a normal worker on Linux/macOS).
    Elsewhere the block is not interrupted; a job that hangs is then caught
    by lost-job recovery instead.
    """
    usable = (
        hasattr(signal, 'SIGALRM')
        and threading.current_thread() is threading.main_thread()
    )
    if not usable:
        yield
        return

    def on_alarm(signum, frame):
        raise JobTimedOut(f'Timed out after {seconds}s')

    previous = signal.signal(signal.SIGALRM, on_alarm)
    signal.setitimer(signal.ITIMER_REAL, seconds)
    try:
        yield
    finally:
        signal.setitimer(signal.ITIMER_REAL, 0)
        signal.signal(signal.SIGALRM, previous)


def release_connections() -> None:
    """A long-lived process must not keep dead or expired database
    connections (CONN_MAX_AGE). One inside a transaction is left alone: that
    is a test running jobs in its own transaction."""
    for connection in connections.all(initialized_only=True):
        if not connection.in_atomic_block:
            connection.close_if_unusable_or_obsolete()


def class_path(error: BaseException) -> str:
    cls = type(error)
    return f'{cls.__module__}.{cls.__qualname__}'


class Worker:
    def __init__(
        self,
        backend: QueueBackend,
        *,
        queues: list[str] | None = None,
        sleep: float = 1.0,
        max_sleep: float | None = None,
        stop_when_empty: bool = False,
        max_jobs: int | None = None,
        max_time: float | None = None,
        worker_id: str | None = None,
        include_delayed: bool = False,
        heartbeat: bool = False,
        watchdog: bool = False,
        output=None,
    ):
        self.backend = backend
        self.queues = queues or ['*']
        # an idle worker waits `sleep` seconds, doubling up to `max_sleep`
        self.sleep = sleep
        self.max_sleep = max(sleep if max_sleep is None else max_sleep, sleep)
        self.stop_when_empty = stop_when_empty
        self.max_jobs = max_jobs
        self.max_time = max_time
        self.worker_id = (worker_id or make_worker_id())[:64]
        self.include_delayed = include_delayed  # tests: ignore run_after/backoff
        self.heartbeat = heartbeat and bool(backend.heartbeat)
        # look for lost jobs often enough to notice a silent worker soon
        self.maintain_every = MAINTENANCE_EVERY
        if self.heartbeat and backend.heartbeat_timeout:
            self.maintain_every = min(
                MAINTENANCE_EVERY, max(backend.heartbeat_timeout / 2, 1)
            )
        self.watchdog = watchdog
        self.output = output or (lambda line: None)
        self.processed = 0
        self.started_at = timezone.now()
        self._stop = threading.Event()
        # shared with the monitor thread
        self._current: JobRecord | None = None  # the job being processed
        self._deadline: float | None = None  # its code must return by then
        self._monitor_stop = threading.Event()

    # -- loop -------------------------------------------------------------
    def stop(self, *args) -> None:
        """Finish the current job, then exit (SIGTERM / first Ctrl+C)."""
        self._stop.set()

    def run(self) -> int:
        started = time.monotonic()
        next_maintenance = 0.0
        idle = self.sleep
        monitor = self._start_monitor()

        try:
            while not self._stop.is_set():
                release_connections()

                clock = time.monotonic()
                if clock >= next_maintenance:
                    next_maintenance = clock + self.maintain_every
                    self.maintain()

                record = self.reserve()
                if record is None:
                    if self.stop_when_empty:
                        break
                    # nothing to do: wait longer each time, but wake up as
                    # soon as a job is queued (where the storage can tell)
                    self.backend.wait_for_job(idle, self._stop)
                    idle = min(idle * 2, self.max_sleep)
                else:
                    idle = self.sleep
                    self._current = record
                    try:
                        self.process(record)
                    except Exception:
                        # e.g. the queue went away while saving the outcome:
                        # the job is picked up again by lost-job recovery
                        logger.exception('Could not finish job %s', record.id)
                    finally:
                        self._current = None
                    self.processed += 1

                if self.max_jobs and self.processed >= self.max_jobs:
                    break
                if self.max_time and time.monotonic() - started >= self.max_time:
                    break
        finally:
            self._stop_monitor(monitor)

        return self.processed

    def reserve(self) -> JobRecord | None:
        now = None
        if self.include_delayed:
            now = timezone.now() + timedelta(days=36500)
        try:
            return self.backend.reserve(
                self.queues, self.worker_id, now, heartbeat=self.heartbeat
            )
        except Exception:
            # the database or Redis is away: keep the worker alive
            logger.exception('Could not reach the queue')
            self._stop.wait(max(self.sleep, 1))
            return None

    def maintain(self, prune: bool = True) -> None:
        """Recover lost jobs, send on what the outbox kept, and (one worker
        per PRUNE_EVERY) delete old finished jobs."""
        try:
            recovered = self.backend.recover_lost()
            if recovered:
                logger.warning('Recovered %s lost job(s)', recovered)
        except Exception:
            logger.exception('Queue maintenance failed')

        try:
            moved = self.backend.drain_outbox()
            if moved:
                logger.warning('Queued %s job(s) kept in the outbox', moved)
        except Exception:
            logger.warning('The outbox cannot be emptied yet', exc_info=True)

        if prune:
            try:
                self.prune()
            except Exception:
                logger.exception('Pruning old jobs failed')

    def prune(self) -> None:
        backend = self.backend
        if backend.keep_results is None and backend.keep_failed is None:
            return
        # the lock is never released: it expires after PRUNE_EVERY, so all
        # the workers together prune once per PRUNE_EVERY
        if not backend.acquire_lock(PRUNE_LOCK, self.worker_id, PRUNE_EVERY):
            return
        now = timezone.now()
        if backend.keep_results is not None:
            backend.prune(now - timedelta(seconds=backend.keep_results))
        if backend.keep_failed is not None:
            backend.prune_failed(now - timedelta(seconds=backend.keep_failed))

    # -- monitor thread: heartbeat and watchdog ---------------------------
    def _start_monitor(self) -> threading.Thread | None:
        if not (self.heartbeat or self.watchdog):
            return None
        self._monitor_stop.clear()
        if self.heartbeat:
            self._report()
        thread = threading.Thread(
            target=self._monitor, name=f'b_queue-monitor-{self.worker_id}', daemon=True
        )
        thread.start()
        return thread

    def _stop_monitor(self, thread: threading.Thread | None) -> None:
        if thread is None:
            return
        self._monitor_stop.set()
        thread.join(timeout=10)
        if self.heartbeat:
            try:
                self.backend.worker_gone(self.worker_id)
            except Exception:
                logger.warning('Could not sign this worker off', exc_info=True)

    def _monitor(self) -> None:
        every = self.backend.heartbeat or 0
        next_beat = time.monotonic() + every
        try:
            while not self._monitor_stop.wait(1):
                if self.watchdog:
                    self._check_deadline()
                if self.heartbeat and time.monotonic() >= next_beat:
                    next_beat = time.monotonic() + every
                    self._beat()
        finally:
            connections.close_all()  # this thread's own connections

    def _beat(self) -> None:
        record = self._current
        try:
            if record is not None and record.status == RUNNING:
                self.backend.beat(record)
            self._report(record)
        except Exception:
            logger.warning('Heartbeat failed', exc_info=True)

    def _report(self, record: JobRecord | None = None) -> None:
        try:
            self.backend.worker_seen(
                {
                    'id': self.worker_id,
                    'hostname': socket.gethostname(),
                    'pid': os.getpid(),
                    'queues': self.queues,
                    'started_at': self.started_at,
                    'last_seen_at': timezone.now(),
                    'job_id': record.id if record else None,
                    'task_path': record.task_path if record else None,
                    'processed': self.processed,
                }
            )
        except Exception:
            logger.warning('Could not report this worker', exc_info=True)

    def _check_deadline(self) -> None:
        record, deadline = self._current, self._deadline
        if record is None or deadline is None or time.monotonic() < deadline:
            return

        logger.critical(
            'Job %s %s is still running %ss past its %ss timeout and cannot be '
            'interrupted: ending worker %s so that the job can run again',
            record.task_path,
            record.id,
            HARD_KILL_AFTER,
            record.timeout,
            self.worker_id,
        )
        try:
            # a copy: the stuck main thread still holds the original
            lost = replace(
                record, worker_ids=list(record.worker_ids), errors=list(record.errors)
            )
            self.backend.lost_outcome(
                lost,
                timezone.now(),
                reason=(
                    f'Still running {HARD_KILL_AFTER}s past its {record.timeout}s '
                    'timeout and not interruptible (stuck outside Python code?): '
                    'the watchdog ended its worker.'
                ),
            )
            if self.backend.save(lost) and lost.status == FAILED:
                self._send_finished(lost, None)
            if record.overlap_key:
                self.backend.release_lock(record.overlap_key, record.id)
        except Exception:
            logger.exception('Could not hand the job back; recovery will')
        finally:
            for handler in logging.getLogger().handlers + logger.handlers:
                try:
                    handler.flush()
                except Exception:
                    pass
            self._exit(EXIT_HUNG)

    @staticmethod
    def _exit(status: int) -> None:
        os._exit(status)

    # -- one job ----------------------------------------------------------
    def process(self, record: JobRecord) -> None:
        backend = self.backend

        try:
            task = load_task(record.task_path)
        except Exception as error:
            # the code is gone or renamed: retrying cannot help
            self._failed(record, None, error, final=True)
            return

        lock = record.overlap_key
        if lock and not backend.acquire_lock(
            lock, record.id, record.timeout + backend.lost_grace
        ):
            self._hold_back(record)
            return

        began = time.monotonic()
        self._say(record, 'RUNNING')
        try:
            result = build_result(record, task)
            task_started.send(sender=type(backend), task_result=result)

            args = record.args
            if task.takes_context:
                args = [TaskContext(task_result=result), *args]
            with activate(record.context), time_limit(record.timeout):
                self._deadline = time.monotonic() + record.timeout + HARD_KILL_AFTER
                try:
                    value = task.call(*args, **record.kwargs)
                finally:
                    self._deadline = None

            # a Decimal or date in the return value must not turn a job that
            # did its work into a failed one
            record.return_value = json.loads(json.dumps(value, default=str))
        except BaseException as error:
            self._failed(record, task, error, began=began)
            if not isinstance(error, Exception):
                raise  # KeyboardInterrupt, SystemExit: stop the worker
        else:
            record.status = SUCCESSFUL
            record.finished_at = timezone.now()
            record.timeout_at = None
            if self._save(record):
                self._say(record, 'DONE', began)
                self._send_finished(record, task)
        finally:
            if lock:
                backend.release_lock(lock, record.id)

    def _failed(self, record, task, error, *, final=False, began=None) -> None:
        now = timezone.now()
        record.add_error(class_path(error), ''.join(format_exception(error)))
        record.timeout_at = None

        retry = (
            not final and not isinstance(error, Fail) and record.attempts < record.tries
        )
        if retry:
            wait = getattr(error, 'delay', None) if isinstance(error, Retry) else None
            if wait is None:
                wait = record.backoff_for(record.attempts)
            record.status = READY
            record.available_at = now + timedelta(seconds=wait)
            if self._save(record):
                self._say(record, f'RETRY in {wait:g}s', began)
                logger.warning(
                    'Job %s %s failed (attempt %s of %s), retrying in %ss: %r',
                    record.task_path,
                    record.id,
                    record.attempts,
                    record.tries,
                    wait,
                    error,
                )
            return

        record.status = FAILED
        record.finished_at = now
        if self._save(record):
            self._say(record, 'FAIL', began)
            if task is None:
                logger.error('Job %s %s failed: %r', record.task_path, record.id, error)
            else:
                # sent inside the except block: Django's own receiver logs
                # the traceback from there
                self._send_finished(record, task)

    def _hold_back(self, record) -> None:
        """Another job with the same without_overlapping key is running:
        look at this one again shortly. It was not run, so the attempt is
        not counted."""
        record.status = READY
        record.worker_ids.pop()
        record.timeout_at = None
        record.available_at = timezone.now() + timedelta(
            seconds=self.backend.overlap_retry
        )
        self._save(record)

    def _save(self, record) -> bool:
        if self.backend.save(record):
            return True
        logger.warning(
            'Job %s %s ran past its timeout and was taken over; its result is dropped',
            record.task_path,
            record.id,
        )
        return False

    def _send_finished(self, record, task) -> None:
        try:
            task_finished.send(
                sender=type(self.backend), task_result=build_result(record, task)
            )
        except Exception:
            logger.exception('A task_finished receiver failed')

    def _say(self, record, state, began=None) -> None:
        took = f' {(time.monotonic() - began) * 1000:.0f}ms' if began else ''
        self.output(
            f'{datetime.now():%Y-%m-%d %H:%M:%S} {record.task_path} '
            f'{record.id[:8]} {state}{took}'
        )
