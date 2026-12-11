"""Tables of the database backend (unused, but harmless, with Redis)."""

import uuid

from django.db import models
from django.tasks import TaskResultStatus


class Job(models.Model):
    """One queued job, from enqueue to its final state."""

    id = models.UUIDField(primary_key=True, default=uuid.uuid4, editable=False)
    task_path = models.CharField(max_length=255)
    queue_name = models.CharField(max_length=100, default='default')
    priority = models.SmallIntegerField(default=0)
    backend_name = models.CharField(max_length=100, default='default')
    args_kwargs = models.JSONField(default=dict)
    status = models.CharField(
        max_length=10,
        choices=TaskResultStatus.choices,
        default=TaskResultStatus.READY,
    )

    enqueued_at = models.DateTimeField()
    available_at = models.DateTimeField()
    started_at = models.DateTimeField(null=True, blank=True)
    finished_at = models.DateTimeField(null=True, blank=True)
    last_attempted_at = models.DateTimeField(null=True, blank=True)
    timeout_at = models.DateTimeField(null=True, blank=True)
    # While running: the last sign of life from the worker running it
    heartbeat_at = models.DateTimeField(null=True, blank=True)

    worker_ids = models.JSONField(default=list)
    # Held (not null) while the job blocks other enqueues with the same key.
    # NULLs never collide in a unique index, on every database.
    unique_key = models.CharField(max_length=64, null=True, blank=True, unique=True)
    # tries, backoff, timeout, unique_until, unique_for, overlap_key
    options = models.JSONField(default=dict)
    # set only when a context provider is configured (multi-tenancy)
    context = models.JSONField(null=True, blank=True)
    # the schedule entry that queued the job, if one did
    schedule = models.CharField(max_length=255, null=True, blank=True)
    return_value = models.JSONField(null=True, blank=True)
    errors = models.JSONField(default=list)

    class Meta:
        db_table = 'b_queue_job'
        indexes = [
            # the worker's "next job" query, on named queues ...
            models.Index(
                fields=[
                    'status',
                    'queue_name',
                    '-priority',
                    'available_at',
                    'enqueued_at',
                ],
                name='b_queue_job_queue_idx',
            ),
            # ... and on every queue (`queue_work` without --queue)
            models.Index(
                fields=['status', '-priority', 'available_at', 'enqueued_at'],
                name='b_queue_job_ready_idx',
            ),
            models.Index(fields=['status', 'timeout_at'], name='b_queue_job_lost_idx'),
            models.Index(fields=['status', 'finished_at'], name='b_queue_job_done_idx'),
            models.Index(fields=['task_path'], name='b_queue_job_task_idx'),
            # the admin's schedules page: the latest jobs of an entry
            models.Index(
                fields=['schedule', '-enqueued_at'], name='b_queue_job_sched_idx'
            ),
        ]

    def __str__(self) -> str:
        return f'{self.task_path} [{self.status}]'

    @property
    def attempts(self) -> int:
        return len(self.worker_ids)


class ScheduleRun(models.Model):
    """The last time slot each schedule entry was queued for. This is what
    makes an entry run once per slot, however many schedulers are running."""

    name = models.CharField(max_length=255, unique=True)
    last_due_at = models.DateTimeField()
    last_run_at = models.DateTimeField(null=True, blank=True)

    class Meta:
        db_table = 'b_queue_schedule_run'
        verbose_name = 'schedule'
        verbose_name_plural = 'schedules'

    def __str__(self) -> str:
        return self.name


class Lock(models.Model):
    """A lock with an expiry, behind without_overlapping."""

    key = models.CharField(max_length=64, primary_key=True)
    owner = models.CharField(max_length=64)
    expires_at = models.DateTimeField()

    class Meta:
        db_table = 'b_queue_lock'

    def __str__(self) -> str:
        return self.key


class QueueWorker(models.Model):
    """A running worker process, as last reported by its heartbeat."""

    id = models.CharField(max_length=64, primary_key=True)
    hostname = models.CharField(max_length=255)
    pid = models.IntegerField()
    queues = models.JSONField(default=list)
    started_at = models.DateTimeField()
    last_seen_at = models.DateTimeField()
    # the job it is running now, if any
    job_id = models.CharField(max_length=64, null=True, blank=True)
    task_path = models.CharField(max_length=255, null=True, blank=True)
    processed = models.IntegerField(default=0)

    class Meta:
        db_table = 'b_queue_worker'
        verbose_name = 'worker'
        verbose_name_plural = 'workers'

    def __str__(self) -> str:
        return self.id


class OutboxJob(models.Model):
    """A job that could not be sent to Redis (it was unreachable). Workers
    send it on as soon as Redis answers again."""

    id = models.UUIDField(primary_key=True)
    backend_name = models.CharField(max_length=100)
    data = models.TextField()  # the JobRecord as JSON
    created_at = models.DateTimeField(auto_now_add=True)
    error = models.TextField(blank=True)

    class Meta:
        db_table = 'b_queue_outbox'
        indexes = [models.Index(fields=['created_at'], name='b_queue_outbox_idx')]

    def __str__(self) -> str:
        return str(self.id)
