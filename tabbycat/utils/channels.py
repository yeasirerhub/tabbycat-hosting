import logging
from functools import partial

from asgiref.sync import async_to_sync
from channels.layers import get_channel_layer
from django.db import transaction

logger = logging.getLogger(__name__)


def _run_worker_message(channel, message):
    """Run a worker job directly in the web process.

    The free Render instance does not have enough memory to run a web server
    and a separate worker process together. Running the job inline keeps
    email notifications and allocation tasks working on the free plan.
    """
    try:
        if channel == 'notifications':
            from notifications.consumers import NotificationQueueConsumer
            getattr(NotificationQueueConsumer(), message['type'])(message)
        elif channel == 'adjallocation':
            from adjallocation.consumers import AdjudicatorAllocationWorkerConsumer
            getattr(AdjudicatorAllocationWorkerConsumer(), message['type'])(message)
        elif channel == 'venues':
            from venues.consumers import VenuesWorkerConsumer
            getattr(VenuesWorkerConsumer(), message['type'])(message)
        else:
            async_to_sync(get_channel_layer().send)(channel, message)
    except Exception:
        logger.exception("Failed to run worker message on channel %s", channel)


def send_on_commit(channel, message):
    """Run a worker job only once its inputs are committed."""
    transaction.on_commit(partial(_run_worker_message, channel, message))


def group_send_on_commit(group, message):
    """Broadcast committed changes without failing the request if a listener is unavailable."""
    transaction.on_commit(partial(async_to_sync(get_channel_layer().group_send), group, message), robust=True)
