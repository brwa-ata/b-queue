import json

from django.core.management.base import CommandError
from django.utils import timezone

from b_queue.management.commands._base import QueueCommand


class Command(QueueCommand):
    help = (
        'Show how many jobs are waiting, delayed, running and failed, how long '
        'the oldest ready job has waited, and the workers. With --max-latency, '
        '--max-failed or --min-workers it is a health check: it exits with '
        'status 1 when a limit is crossed.'
    )

    def add_arguments(self, parser):
        super().add_arguments(parser)
        parser.add_argument('--json', action='store_true', help='Print JSON')
        parser.add_argument(
            '--max-latency',
            type=float,
            help='Fail when a ready job has waited longer than this (seconds)',
        )
        parser.add_argument(
            '--max-failed', type=int, help='Fail when more jobs than this failed'
        )
        parser.add_argument(
            '--min-workers', type=int, help='Fail when fewer workers are alive'
        )

    def handle(self, *args, **options):
        backend = self.backend(options)
        stats = backend.stats()
        workers = backend.workers()
        alive = [worker for worker in workers if worker['alive']]
        stats['workers'] = len(alive)

        if options['json']:
            self.stdout.write(
                json.dumps({**stats, 'worker_list': workers}, default=str, indent=2)
            )
        else:
            self._print(stats, workers)

        problems = []
        if options['max_latency'] is not None and (
            stats['latency'] > options['max_latency']
        ):
            problems.append(
                f'a ready job has waited {stats["latency"]:.0f}s '
                f'(limit {options["max_latency"]:g}s)'
            )
        if (
            options['max_failed'] is not None
            and stats['failed'] > options['max_failed']
        ):
            problems.append(
                f'{stats["failed"]} failed jobs (limit {options["max_failed"]})'
            )
        if options['min_workers'] is not None and len(alive) < options['min_workers']:
            problems.append(
                f'{len(alive)} worker(s) alive (minimum {options["min_workers"]})'
            )
        if problems:
            raise CommandError('Unhealthy: ' + '; '.join(problems))

    def _print(self, stats, workers):
        for name in ('ready', 'delayed', 'running', 'failed'):
            self.stdout.write(f'{name:<8} {stats[name]}')
        for queue, size in stats['queues'].items():
            self.stdout.write(f'  queue {queue}: {size} ready')
        self.stdout.write(f'latency  {stats["latency"]:.1f}s')

        now = timezone.now()
        self.stdout.write(f'workers  {stats["workers"]} alive')
        for worker in workers:
            seen = (now - worker['last_seen_at']).total_seconds()
            state = 'alive' if worker['alive'] else 'SILENT'
            job = f' running {worker["task_path"]}' if worker['job_id'] else ''
            self.stdout.write(
                f'  {worker["id"]}  {state}, seen {seen:.0f}s ago, '
                f'{worker["processed"]} job(s){job}'
            )
