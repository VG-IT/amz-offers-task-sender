# -*- coding: utf-8 -*-
"""Live offer checks, catalog fill and keyword searches: claim work from
em-products and hand it to the SP-API workers (em-spapi-celery).

em-ops queues the work in em-products. Each cycle, for every marketplace in
``[live_dispatch] spapi_marketplaces``:

- live offer checks go to the single-ASIN offer queue
  ``SpapiSingleItemOfferUpdate_<MP>``, one check per message
  (``live_offer_check_spapi``), at Redis priority 0: the queue's base list,
  which the offer worker reads before ``:1`` to ``:9``;
- catalog fetches go to the bulk catalog queue ``SpapiCatalogItemsUpdate_<MP>``,
  up to 20 ASINs per message (``spapi_catalog_fill``), also at priority 0,
  ahead of the bulk catalog refreshes;
- keyword searches of em-ops' product selection go to the same catalog queue,
  one search per message (``spapi_catalog_search``), at priority 1: after the
  catalog fetches, ahead of the bulk refreshes.

Per queue: skip when the list of that priority already holds more than
``low_water`` messages (that deployment is behind or down; the work stays
pending in em-products), else claim up to the cycle's share of rows of that
marketplace and enqueue them with an expiry a minute (a search: 12 minutes)
before their lease runs out. Rows that could not be enqueued are released at
once. Only SP-API checks are claimed; eBay checks are not supported for now.

The dispatcher never calls SP-API; the workers post results straight back to
em-products.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass, field
from typing import Any, Callable, Mapping

logger = logging.getLogger("carts_amz_offers.live_dispatch")

# getItemOffers takes one ASIN; searchCatalogItems up to 20.
OFFER_CHUNK = 1
CATALOG_CHUNK = 20
# A search takes up to 50 requests.
SEARCH_CHUNK = 1
# Redis priority (0 = highest, the base list; 9 = lowest).
LIVE_PRIORITY = 0
SEARCH_PRIORITY = 1
OFFER_LEASE_SECONDS = 600
CATALOG_LEASE_SECONDS = 1800
SEARCH_LEASE_SECONDS = 1800
# From a message's expiry to the end of the lease: time for the worker to run
# one that it took at the last moment. A search asks for no more pages after
# 10 minutes (MAX_SECONDS in em-spapi-celery's catalog_search); its last page
# may still be throttled for over a minute.
RUN_SECONDS = 60
SEARCH_RUN_SECONDS = 720
OFFER_TASK = "live_offer_check_spapi"
CATALOG_TASK = "spapi_catalog_fill"
SEARCH_TASK = "spapi_catalog_search"

Rows = list[Mapping[str, Any]]


def offer_queue(marketplace: str) -> str:
    return "SpapiSingleItemOfferUpdate_{}".format(marketplace.upper())


def catalog_queue(marketplace: str) -> str:
    return "SpapiCatalogItemsUpdate_{}".format(marketplace.upper())


def priority_list(queue: str, priority: int) -> str:
    """Redis list of ``queue`` at ``priority`` (em-spapi-celery transport
    options: sep ``:``, priority 0 = the base list)."""
    return "{}:{}".format(queue, priority) if priority else queue


@dataclass(frozen=True)
class DispatchSettings:
    """``[live_dispatch]`` of the config."""

    spapi_marketplaces: tuple[str, ...] = ()
    offer_checks_per_cycle: int = 20
    catalog_chunks_per_cycle: int = 3
    catalog_searches_per_cycle: int = 2
    low_water: int = 2

    @classmethod
    def from_config(cls, config: Mapping[str, Any]) -> "DispatchSettings":
        cfg = config.get("live_dispatch") or {}
        marketplaces = tuple(
            m.strip().upper()
            for m in str(cfg.get("spapi_marketplaces") or "").replace(";", ",").split(",")
            if m.strip()
        )
        return cls(
            spapi_marketplaces=tuple(dict.fromkeys(marketplaces)),
            offer_checks_per_cycle=int(cfg.get("offer_checks_per_cycle", 20)),
            catalog_chunks_per_cycle=int(cfg.get("catalog_chunks_per_cycle", 3)),
            catalog_searches_per_cycle=int(cfg.get("catalog_searches_per_cycle", 2)),
            low_water=int(cfg.get("low_water", 2)),
        )


@dataclass
class DispatchStats:
    queues: dict[str, dict[str, Any]] = field(default_factory=dict)
    errors: list[str] = field(default_factory=list)

    def queue(self, name: str) -> dict[str, Any]:
        return self.queues.setdefault(
            name, {"claimed": 0, "enqueued": 0, "released": 0, "skipped": None}
        )

    def as_dict(self) -> dict[str, Any]:
        return {"queues": self.queues, "errors": self.errors[:20]}


class QueueDispatcher:
    def __init__(
        self,
        queue_length: Callable[[str, int], int],
        enqueue: Callable[[str, str, tuple, int, int], Any],
        low_water: int = 2,
    ):
        """``queue_length(queue, priority)`` → messages waiting in that
        priority's list (0 for a missing list);
        ``enqueue(task_name, queue, args, expires_seconds, priority)``."""
        self.queue_length = queue_length
        self.enqueue = enqueue
        self.low_water = int(low_water)

    def dispatch(
        self,
        stats: DispatchStats,
        *,
        queue: str,
        task: str,
        claim: Callable[[int], Rows],
        release: Callable[[Rows, str], Any],
        args: Callable[[Rows], tuple],
        chunk_size: int,
        chunks: int,
        lease_seconds: int,
        priority: int = LIVE_PRIORITY,
        run_seconds: int = RUN_SECONDS,
    ) -> int:
        """One queue's turn; returns the rows enqueued."""
        name = priority_list(queue, priority)
        entry = stats.queue(name)
        if chunks <= 0:
            entry["skipped"] = "disabled"
            return 0
        try:
            waiting = int(self.queue_length(queue, priority))
        except Exception as error:  # unknown backlog: do not claim
            logger.exception("[LiveDispatch] queue length of %s failed", name)
            stats.errors.append("length {}: {}".format(name, error))
            entry["skipped"] = "length unknown"
            return 0
        if waiting > self.low_water:
            entry["skipped"] = "backlog {}".format(waiting)
            return 0

        try:
            rows = list(claim(chunk_size * chunks) or [])
        except Exception as error:
            logger.exception("[LiveDispatch] claim for %s failed", name)
            stats.errors.append("claim {}: {}".format(name, error))
            return 0
        entry["claimed"] += len(rows)

        expires = max(60, int(lease_seconds) - run_seconds)
        failed: Rows = []
        last_error: Exception | None = None
        for start in range(0, len(rows), chunk_size):
            chunk = rows[start : start + chunk_size]
            try:
                self.enqueue(task, queue, args(chunk), expires, priority)
                entry["enqueued"] += len(chunk)
            except Exception as error:
                logger.exception("[LiveDispatch] enqueue to %s failed", name)
                failed.extend(chunk)
                last_error = error
        if failed:
            stats.errors.append("enqueue {}: {}".format(name, last_error))
            try:
                release(failed, "enqueue failed: {}".format(last_error))
                entry["released"] += len(failed)
            except Exception as error:  # the lease runs out instead
                stats.errors.append("release {}: {}".format(name, error))
        return entry["enqueued"]


def dispatch_offer_checks(
    client: Any,
    dispatcher: QueueDispatcher,
    settings: DispatchSettings,
    worker: str | None = None,
    stats: DispatchStats | None = None,
) -> DispatchStats:
    """Live offer checks of each configured SP-API marketplace."""
    stats = stats or DispatchStats()

    def release(rows: Rows, error: str) -> None:
        client.submit_offer_check_results(
            [
                {"id": row["id"], "availability": "unknown", "release": True, "error": error}
                for row in rows
            ]
        )

    for marketplace in settings.spapi_marketplaces:
        dispatcher.dispatch(
            stats,
            queue=offer_queue(marketplace),
            task=OFFER_TASK,
            claim=lambda n, mp=marketplace: client.claim_offer_checks(
                providers=["spapi"],
                marketplaces=[mp],
                limit=n,
                worker=worker,
                lease_seconds=OFFER_LEASE_SECONDS,
            ),
            release=release,
            args=lambda chunk, mp=marketplace: (mp, list(chunk)),
            chunk_size=OFFER_CHUNK,
            chunks=settings.offer_checks_per_cycle,
            lease_seconds=OFFER_LEASE_SECONDS,
        )
    return stats


def dispatch_catalog_fetches(
    client: Any,
    dispatcher: QueueDispatcher,
    settings: DispatchSettings,
    worker: str | None = None,
    stats: DispatchStats | None = None,
) -> DispatchStats:
    """Catalog fetches of each configured SP-API marketplace."""
    stats = stats or DispatchStats()

    def release(rows: Rows, error: str) -> None:
        client.submit_catalog_fetch_results(
            [
                {"id": row["id"], "outcome": "unknown", "release": True, "error": error}
                for row in rows
            ]
        )

    for marketplace in settings.spapi_marketplaces:
        dispatcher.dispatch(
            stats,
            queue=catalog_queue(marketplace),
            task=CATALOG_TASK,
            claim=lambda n, mp=marketplace: client.claim_catalog_fetches(
                marketplaces=[mp],
                limit=n,
                worker=worker,
                lease_seconds=CATALOG_LEASE_SECONDS,
            ),
            release=release,
            args=lambda chunk, mp=marketplace: (mp, list(chunk)),
            chunk_size=CATALOG_CHUNK,
            chunks=settings.catalog_chunks_per_cycle,
            lease_seconds=CATALOG_LEASE_SECONDS,
        )
    return stats


def dispatch_catalog_searches(
    client: Any,
    dispatcher: QueueDispatcher,
    settings: DispatchSettings,
    worker: str | None = None,
    stats: DispatchStats | None = None,
) -> DispatchStats:
    """Keyword searches of each configured SP-API marketplace."""
    stats = stats or DispatchStats()

    def release(rows: Rows, error: str) -> None:
        client.submit_catalog_search_results(
            [
                {"id": row["id"], "outcome": "unknown", "release": True, "error": error}
                for row in rows
            ]
        )

    for marketplace in settings.spapi_marketplaces:
        dispatcher.dispatch(
            stats,
            queue=catalog_queue(marketplace),
            task=SEARCH_TASK,
            claim=lambda n, mp=marketplace: client.claim_catalog_searches(
                marketplaces=[mp],
                limit=n,
                worker=worker,
                lease_seconds=SEARCH_LEASE_SECONDS,
            ),
            release=release,
            args=lambda chunk, mp=marketplace: (mp, list(chunk)),
            chunk_size=SEARCH_CHUNK,
            chunks=settings.catalog_searches_per_cycle,
            lease_seconds=SEARCH_LEASE_SECONDS,
            priority=SEARCH_PRIORITY,
            run_seconds=SEARCH_RUN_SECONDS,
        )
    return stats
