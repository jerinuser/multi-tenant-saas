from celery import Celery

from app.core.config import get_settings


def make_celery() -> Celery:
    settings = get_settings()
    app = Celery(
        "batch_analyzer",
        broker=settings.celery_broker_url,
        backend=settings.celery_result_backend,
        include=["app.workers.tasks"],
    )

    app.conf.update(
        # Serialisation
        task_serializer="json",
        result_serializer="json",
        accept_content=["json"],
        # Reliability
        task_acks_late=True,          # ACK only after task completes (survive worker crash)
        task_reject_on_worker_lost=True,  # Re-queue if worker dies mid-task
        task_acks_on_failure_or_timeout=False,
        # Routing
        task_default_queue="batches",
        task_queues={
            "batches": {},   # orchestration tasks
            "chunks": {},    # per-chunk processing tasks
        },
        # Result expiry (24h)
        result_expires=86400,
        # Avoid prefetching too many tasks at once
        worker_prefetch_multiplier=1,
        # Timezone
        timezone="UTC",
    )

    return app


celery_app = make_celery()