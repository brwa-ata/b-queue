"""Load and crash test against a real PostgreSQL (and Redis).

    uv run python -m tests.load --backend default --jobs 20000 --workers 8
    uv run python -m tests.load --backend redis --jobs 20000 --workers 8 --outage

It queues --jobs jobs, runs --workers `queue_work` processes, SIGKILLs
--kill of them mid-run (as the kernel's OOM killer or a hard deploy would)
and starts replacements, then checks that every job ran: none lost, and
only the jobs that were cut short ran twice. It then measures how fast an
idle worker picks up a new job.

--outage (Redis only) stops Redis for a moment while jobs are being queued:
those jobs must wait in the outbox and still run.

It uses its own database (BQ_LOAD_POSTGRES, default
postgres://postgres@localhost:5432/b_queue_load, created if missing) and, for
Redis, starts its own redis-server on port 6391: nothing of yours is touched.
"""

import argparse
import os
import random
import shutil
import signal
import statistics
import subprocess
import sys
import tempfile
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
os.environ.setdefault('DJANGO_SETTINGS_MODULE', 'tests.load_settings')

import django  # noqa: E402

django.setup()

from django.db import connection  # noqa: E402
from django.tasks import task_backends  # noqa: E402

from b_queue import task  # noqa: E402


@task(tries=3, backoff=0, timeout=30)
def load_job(number, sleep_ms=5):
    """Simulates a short I/O-bound job and records that it ran."""
    time.sleep(sleep_ms / 1000)
    with connection.cursor() as cursor:
        cursor.execute('INSERT INTO load_runs (number) VALUES (%s)', [number])


# -- setup ----------------------------------------------------------------------
def create_database():
    import psycopg

    settings = connection.settings_dict
    name = settings['NAME']
    assert 'load' in name, f'refusing to use database {name!r}'
    admin = psycopg.connect(
        host=settings['HOST'],
        port=settings['PORT'],
        user=settings['USER'],
        password=settings['PASSWORD'],
        dbname='postgres',
        autocommit=True,
    )
    exists = admin.execute(
        'SELECT 1 FROM pg_database WHERE datname = %s', [name]
    ).fetchone()
    if not exists:
        admin.execute(f'CREATE DATABASE "{name}"')
    admin.close()


def reset(backend):
    from django.core.management import call_command

    call_command('migrate', verbosity=0)
    with connection.cursor() as cursor:
        cursor.execute(
            'CREATE TABLE IF NOT EXISTS load_runs (number integer NOT NULL, '
            'at timestamptz NOT NULL DEFAULT now())'
        )
        cursor.execute(
            'TRUNCATE load_runs, b_queue_job, b_queue_lock, b_queue_worker, '
            'b_queue_outbox'
        )
    if backend.alias == 'redis':
        keys = backend.client.keys(backend.prefix + '*')
        if keys:
            backend.client.delete(*keys)


class RedisServer:
    """A throwaway redis-server, so that an outage can be staged."""

    def __init__(self, port=6391):
        self.port = port
        self.dir = tempfile.mkdtemp(prefix='b_queue_load_redis_')
        self.process = None

    def start(self):
        self.process = subprocess.Popen(
            [
                'redis-server',
                '--port',
                str(self.port),
                '--dir',
                self.dir,
                '--appendonly',
                'yes',
                '--appendfsync',
                'everysec',
                '--maxmemory-policy',
                'noeviction',
            ],
            stdout=subprocess.DEVNULL,
        )
        for _ in range(50):
            result = subprocess.run(
                ['redis-cli', '-p', str(self.port), 'ping'],
                capture_output=True,
                text=True,
            )
            if result.stdout.strip() == 'PONG':
                return
            time.sleep(0.1)
        raise RuntimeError('redis-server did not start')

    def stop(self):
        if self.process and self.process.poll() is None:
            self.process.terminate()  # SHUTDOWN: the AOF is flushed
            self.process.wait()

    def cleanup(self):
        self.stop()
        shutil.rmtree(self.dir, ignore_errors=True)


class Workers:
    def __init__(self, backend_alias, logs):
        self.alias = backend_alias
        self.logs = logs
        self.processes = []
        self.started = 0

    def start(self):
        self.started += 1
        log = open(self.logs / f'worker-{self.started}.log', 'w')
        process = subprocess.Popen(
            [
                sys.executable,
                '-m',
                'django',
                'queue_work',
                '--backend',
                self.alias,
                '--quiet',
                '--max-sleep',
                '2',
            ],
            cwd=ROOT,
            env={**os.environ, 'PYTHONPATH': str(ROOT)},
            stdout=log,
            stderr=subprocess.STDOUT,
        )
        self.processes.append(process)
        return process

    def kill_one(self):
        alive = [p for p in self.processes if p.poll() is None]
        victim = random.choice(alive)
        victim.send_signal(signal.SIGKILL)
        victim.wait()
        self.processes.remove(victim)

    def stop_all(self):
        for process in self.processes:
            process.send_signal(signal.SIGTERM)
        for process in self.processes:
            try:
                process.wait(timeout=30)
            except subprocess.TimeoutExpired:
                process.kill()


def runs():
    with connection.cursor() as cursor:
        cursor.execute('SELECT count(*), count(DISTINCT number) FROM load_runs')
        return cursor.fetchone()


# -- the test -------------------------------------------------------------------
def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--backend', default='default', choices=['default', 'redis'])
    parser.add_argument('--jobs', type=int, default=20000)
    parser.add_argument('--workers', type=int, default=8)
    parser.add_argument('--kill', type=int, default=3)
    parser.add_argument('--sleep-ms', type=int, default=5)
    parser.add_argument('--outage', action='store_true')
    parser.add_argument('--timeout', type=float, default=600)
    options = parser.parse_args()
    if options.outage and options.backend != 'redis':
        parser.error('--outage needs --backend redis')

    redis_server = None
    if options.backend == 'redis':
        redis_server = RedisServer()
        redis_server.start()

    create_database()
    backend = task_backends[options.backend]
    reset(backend)
    # as `python -m tests.load` this module is __main__: take the task from
    # tests.load so that workers can import it by its path
    from tests.load import load_job as importable

    job = importable.using(backend=options.backend)
    logs = Path(tempfile.mkdtemp(prefix='b_queue_load_logs_'))
    workers = Workers(options.backend, logs)
    report = {}

    try:
        # 1. queue everything (an outage in the middle, if asked)
        started = time.monotonic()
        outage_at = options.jobs // 3 if options.outage else None
        for number in range(options.jobs):
            if number == outage_at:
                redis_server.stop()
                for extra in range(20):
                    job.enqueue(options.jobs + extra, options.sleep_ms)
                redis_server.start()
            job.enqueue(number, options.sleep_ms)
        expected = options.jobs + (20 if options.outage else 0)
        enqueue_time = time.monotonic() - started
        from b_queue.models import OutboxJob

        report['outbox after queueing'] = OutboxJob.objects.count()

        # 2. run them, killing workers on the way
        started = time.monotonic()
        for _ in range(options.workers):
            workers.start()
        kills = sorted(
            random.sample(range(expected // 5, expected * 4 // 5), options.kill)
        )
        killed = 0
        while True:
            total, distinct = runs()
            while killed < len(kills) and distinct >= kills[killed]:
                workers.kill_one()
                workers.start()
                killed += 1
            if distinct >= expected:
                break
            if time.monotonic() - started > options.timeout:
                break
            time.sleep(0.2)
        run_time = time.monotonic() - started
        total, distinct = runs()
        stats = backend.stats()

        # 3. wake-up latency: one job at a time into idle workers
        time.sleep(3)  # let the idle wait reach --max-sleep
        latencies = []
        for sample in range(20):
            before = runs()[0]
            sent = time.monotonic()
            job.enqueue(10_000_000 + sample, 0)
            while runs()[0] == before:
                time.sleep(0.002)
            latencies.append((time.monotonic() - sent) * 1000)
            time.sleep(random.uniform(0.5, 2.5))
        alive = sum(1 for worker in backend.workers() if worker['alive'])
    finally:
        workers.stop_all()
        if redis_server:
            redis_server.cleanup()

    print(f'\nbackend              {options.backend}')
    print(f'jobs                 {expected} ({options.workers} workers)')
    print(
        f'queueing             {enqueue_time:.1f}s '
        f'({expected / enqueue_time:.0f} jobs/s, one process)'
    )
    if options.outage:
        print(
            f'kept in outbox       {report["outbox after queueing"]} during the outage'
        )
    print(f'running              {run_time:.1f}s ({distinct / run_time:.0f} jobs/s)')
    print(f'workers killed       {killed} (SIGKILL mid-run)')
    print(f'jobs that ran        {distinct} of {expected}')
    print(f'lost                 {expected - distinct}')
    print(f'ran twice            {total - distinct} (cut short by a kill)')
    print(f'failed               {stats["failed"]}')
    print(
        f'wake-up latency      median {statistics.median(latencies):.0f}ms, '
        f'max {max(latencies):.0f}ms'
    )
    print(f'workers alive        {alive} (before stopping)')
    print(f'worker logs          {logs}')

    ok = distinct == expected and stats['failed'] == 0 and total - distinct <= killed
    print('\nOK' if ok else '\nPROBLEM')
    return 0 if ok else 1


if __name__ == '__main__':
    sys.exit(main())
