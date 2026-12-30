# -*- coding: utf-8 -*-
"""Dispatch em-products live offer checks, catalog fetches and keyword
searches to the SP-API workers (see ``carts_amz_offers.live_dispatch``).

One cycle per run by default (cron every minute under ``run_with_lock.sh``);
``--loop`` keeps running one cycle per ``--interval`` seconds.
"""

import logging
import socket
import time

import click
import redis

from em_celery import get_config
from em_celery.runtime import setup_cli_logging
from em_celery.scheduling.send import dispatch_task
from em_celery.tasks import live_tasks
from em_celery.tasks.live_tasks import live_offer_check_spapi, spapi_catalog_fill
from em_celery.tools._sender_common import broker_connection, broker_option, normalize_broker
from em_tasks.live_offers import build_client

from carts_amz_offers.live_dispatch import (
    BULK_OFFER_TASK,
    CATALOG_TASK,
    OFFER_TASK,
    SEARCH_TASK,
    DispatchSettings,
    DispatchStats,
    QueueDispatcher,
    dispatch_catalog_fetches,
    dispatch_catalog_searches,
    dispatch_offer_checks,
    priority_list,
)

logger = logging.getLogger("carts_amz_offers.live_cli")

TASKS = {OFFER_TASK: live_offer_check_spapi, CATALOG_TASK: spapi_catalog_fill}
# An em-spapi-celery from before the keyword searches has no such task: the
# checks and fetches are still dispatched, the searches wait in em-products.
# Likewise one from before the bulk checks: all checks and fetches are then
# dispatched as live ones.
for name in (SEARCH_TASK, BULK_OFFER_TASK):
    if hasattr(live_tasks, name):
        TASKS[name] = getattr(live_tasks, name)


def build_dispatcher(broker_url, low_water):
    """QueueDispatcher on the broker: backlog per Redis priority list, sends
    with em-spapi-celery's transport options (priority 0 = the base list)."""
    # from_url decodes percent-encoded passwords (urlparse does not).
    client = redis.Redis.from_url(broker_url)
    connection = broker_connection(broker_url)

    def queue_length(queue, priority):
        return int(client.llen(priority_list(queue, priority)) or 0)

    def enqueue(task_name, queue, args, expires, priority):
        dispatch_task(
            TASKS[task_name],
            args=args,
            queue=queue,
            connection=connection,
            priority=priority,
            expires=expires,
        )

    return QueueDispatcher(queue_length, enqueue, low_water)


def run_cycle(client, dispatcher, settings, worker, offers=True, catalog=True, searches=True):
    stats = {}
    split = BULK_OFFER_TASK in TASKS
    live = False if split else None
    if offers:
        stats["offers"] = dispatch_offer_checks(
            client, dispatcher, settings, worker=worker, stats=DispatchStats(), bulk=live
        ).as_dict()
    if catalog:
        stats["catalog"] = dispatch_catalog_fetches(
            client, dispatcher, settings, worker=worker, stats=DispatchStats(), bulk=live
        ).as_dict()
    if searches:
        stats["searches"] = dispatch_catalog_searches(
            client, dispatcher, settings, worker=worker, stats=DispatchStats()
        ).as_dict()
    # After the searches, which somebody waits for: they share a priority list,
    # and the backlog of one holds the other back.
    if offers and split:
        stats["bulk offers"] = dispatch_offer_checks(
            client, dispatcher, settings, worker=worker, stats=DispatchStats(), bulk=True
        ).as_dict()
    if catalog and split:
        stats["bulk catalog"] = dispatch_catalog_fetches(
            client, dispatcher, settings, worker=worker, stats=DispatchStats(), bulk=True
        ).as_dict()
    for kind, value in stats.items():
        logger.info("[LiveDispatch] %s %s", kind, value)
    return stats


@click.command("Dispatch em-products live offer checks, catalog fetches and keyword searches")
@broker_option()
@click.option(
    "--offers/--no-offers", default=True, show_default=True, help="Dispatch live offer checks."
)
@click.option(
    "--catalog/--no-catalog", default=True, show_default=True, help="Dispatch catalog fetches."
)
@click.option(
    "--searches/--no-searches", default=True, show_default=True, help="Dispatch keyword searches."
)
@click.option("--loop", is_flag=True, help="Keep running, one cycle per --interval.")
@click.option(
    "--interval", type=float, default=60, show_default=True, help="Seconds between cycles."
)
def dispatch_live(broker_url, offers=True, catalog=True, searches=True, loop=False, interval=60):
    """Claim pending checks / fetches / searches of ``[live_dispatch]
    spapi_marketplaces`` from em-products and enqueue them on
    SpapiSingleItemOfferUpdate_{MP} / SpapiCatalogItemsUpdate_{MP}: checks and
    fetches at priority 0, searches, bulk checks and bulk fetches at 1."""
    setup_cli_logging("carts_amz_offers", "amz_live_dispatch.log")
    broker_url = normalize_broker(broker_url)
    config = get_config()
    settings = DispatchSettings.from_config(config)
    if not settings.spapi_marketplaces:
        raise click.ClickException(
            "[live_dispatch] spapi_marketplaces is empty: list the marketplaces "
            "whose SP-API workers consume the live queues"
        )
    client = build_client(config)
    if searches and SEARCH_TASK not in TASKS:
        logger.warning("[LiveDispatch] em-spapi-celery here has no %s, searches skipped", SEARCH_TASK)
        searches = False
    if BULK_OFFER_TASK not in TASKS:
        logger.warning("[LiveDispatch] em-spapi-celery here has no %s, bulk checks go as live ones", BULK_OFFER_TASK)
    dispatcher = build_dispatcher(broker_url, settings.low_water)
    worker = "amz-live-dispatch@{}".format(socket.gethostname())
    logger.info(
        "[LiveDispatch] start marketplaces=%s offers=%s catalog=%s searches=%s loop=%s",
        ",".join(settings.spapi_marketplaces),
        offers,
        catalog,
        searches,
        loop,
    )

    while True:
        started = time.monotonic()
        try:
            run_cycle(
                client,
                dispatcher,
                settings,
                worker,
                offers=offers,
                catalog=catalog,
                searches=searches,
            )
        except Exception:
            if not loop:
                raise
            logger.exception("[LiveDispatch] cycle failed")
        if not loop:
            return
        time.sleep(max(0.0, interval - (time.monotonic() - started)))


if __name__ == "__main__":
    dispatch_live()
