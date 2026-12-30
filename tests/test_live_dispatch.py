# -*- coding: utf-8 -*-

from carts_amz_offers.live_dispatch import (
    DispatchSettings,
    QueueDispatcher,
    dispatch_catalog_fetches,
    dispatch_catalog_searches,
    dispatch_offer_checks,
    priority_list,
)


class FakeClient:
    def __init__(self, pending):
        self.pending = list(pending)
        self.offer_claims = []
        self.catalog_claims = []
        self.search_claims = []
        self.released = []

    def _take(self, marketplaces, limit, provider=None):
        out = [
            r
            for r in self.pending
            if r["marketplace"] in marketplaces and (provider is None or r.get("provider") == provider)
        ][:limit]
        for r in out:
            self.pending.remove(r)
        return out

    def claim_offer_checks(self, providers, marketplaces=None, limit=100, worker=None, lease_seconds=None, **kind):
        self.offer_claims.append(
            dict(providers=providers, marketplaces=marketplaces, limit=limit, worker=worker, lease=lease_seconds, **kind)
        )
        return self._take(marketplaces, limit, provider=providers[0])

    def claim_catalog_fetches(self, marketplaces=None, limit=100, worker=None, lease_seconds=None, **kind):
        self.catalog_claims.append((marketplaces, limit, worker, lease_seconds, *kind.items()))
        return self._take(marketplaces, limit)

    def claim_catalog_searches(self, marketplaces=None, limit=10, worker=None, lease_seconds=None):
        self.search_claims.append((marketplaces, limit, worker, lease_seconds))
        return self._take(marketplaces, limit)

    def submit_catalog_search_results(self, results):
        self.released.extend(results)

    def submit_offer_check_results(self, results):
        self.released.extend(results)

    def submit_catalog_fetch_results(self, results):
        self.released.extend(results)


def rows(marketplace, ids, provider="spapi"):
    return [
        {"id": i, "provider": provider, "marketplace": marketplace, "source_product_id": "B{:09d}".format(i)}
        for i in ids
    ]


class Broker:
    """Redis lists by name: ``Q`` for priority 0, ``Q:n`` above."""

    def __init__(self, lengths=None, fail_queues=()):
        self.lengths = lengths or {}
        self.fail_queues = set(fail_queues)
        self.sent = []
        self.counted = []

    def length(self, queue, priority):
        key = priority_list(queue, priority)
        self.counted.append(key)
        value = self.lengths.get(key, 0)
        if isinstance(value, Exception):
            raise value
        return value

    def enqueue(self, task, queue, args, expires, priority):
        key = priority_list(queue, priority)
        if key in self.fail_queues:
            raise ConnectionError("broker down")
        self.sent.append((task, key, args, expires))


def test_priority_list():
    assert priority_list("SpapiCatalogItemsUpdate_DE", 0) == "SpapiCatalogItemsUpdate_DE"
    assert priority_list("SpapiCatalogItemsUpdate_DE", 9) == "SpapiCatalogItemsUpdate_DE:9"


def test_settings_from_config():
    s = DispatchSettings.from_config(
        {"live_dispatch": {"spapi_marketplaces": "de, uk,DE ;jp", "low_water": "5"}}
    )
    assert s.spapi_marketplaces == ("DE", "UK", "JP")
    assert s.low_water == 5
    assert s.offer_checks_per_cycle == 20 and s.catalog_chunks_per_cycle == 3
    assert DispatchSettings.from_config(
        {"live_dispatch": {"offer_checks_per_cycle": "7"}}
    ).offer_checks_per_cycle == 7
    assert DispatchSettings.from_config({}).spapi_marketplaces == ()


def test_each_check_goes_to_its_single_offer_queue_at_priority_0():
    client = FakeClient(rows("DE", range(1, 51)) + rows("JP", range(100, 103)) + rows("US", [900]))
    broker = Broker()
    settings = DispatchSettings(spapi_marketplaces=("DE", "JP"), offer_checks_per_cycle=20)
    stats = dispatch_offer_checks(client, QueueDispatcher(broker.length, broker.enqueue), settings, worker="d1")

    sent = [(task, key, mp, [r["id"] for r in chunk]) for task, key, (mp, chunk), _ in broker.sent]
    assert sent == [
        ("live_offer_check_spapi", "SpapiSingleItemOfferUpdate_DE", "DE", [i]) for i in range(1, 21)
    ] + [("live_offer_check_spapi", "SpapiSingleItemOfferUpdate_JP", "JP", [i]) for i in range(100, 103)]
    assert all(expires == 540 for *_, expires in broker.sent)
    # Only the priority 0 (base) list is counted.
    assert broker.counted == ["SpapiSingleItemOfferUpdate_DE", "SpapiSingleItemOfferUpdate_JP"]
    assert client.offer_claims[0] == dict(
        providers=["spapi"], marketplaces=["DE"], limit=20, worker="d1", lease=600
    )
    assert stats.queues["SpapiSingleItemOfferUpdate_DE"]["enqueued"] == 20
    assert len(client.pending) == 31  # 30 DE left for the next cycle, US never claimed


def test_a_lower_priority_backlog_does_not_hold_live_checks_back():
    client = FakeClient(rows("DE", [1]))
    broker = Broker(lengths={"SpapiSingleItemOfferUpdate_DE:9": 500})
    dispatch_offer_checks(
        client,
        QueueDispatcher(broker.length, broker.enqueue, low_water=2),
        DispatchSettings(spapi_marketplaces=("DE",)),
    )
    assert [key for _, key, _, _ in broker.sent] == ["SpapiSingleItemOfferUpdate_DE"]


def test_backlogged_or_unknown_queue_is_not_claimed():
    client = FakeClient(rows("DE", [1]) + rows("UK", [2]))
    broker = Broker(
        lengths={
            "SpapiSingleItemOfferUpdate_DE": 3,
            "SpapiSingleItemOfferUpdate_UK": RuntimeError("no broker"),
        }
    )
    stats = dispatch_offer_checks(
        client,
        QueueDispatcher(broker.length, broker.enqueue, low_water=2),
        DispatchSettings(spapi_marketplaces=("DE", "UK")),
    )
    assert client.offer_claims == [] and broker.sent == []
    assert stats.queues["SpapiSingleItemOfferUpdate_DE"]["skipped"] == "backlog 3"
    assert stats.queues["SpapiSingleItemOfferUpdate_UK"]["skipped"] == "length unknown"


def test_enqueue_failure_releases_the_checks():
    client = FakeClient(rows("DE", [1, 2]))
    broker = Broker(fail_queues={"SpapiSingleItemOfferUpdate_DE"})
    stats = dispatch_offer_checks(
        client,
        QueueDispatcher(broker.length, broker.enqueue),
        DispatchSettings(spapi_marketplaces=("DE",)),
    )
    assert [(r["id"], r["release"], r["availability"]) for r in client.released] == [
        (1, True, "unknown"),
        (2, True, "unknown"),
    ]
    assert stats.queues["SpapiSingleItemOfferUpdate_DE"]["released"] == 2 and stats.errors


def test_ebay_checks_are_never_claimed():
    client = FakeClient(rows("US", range(1, 31), provider="ebay"))
    broker = Broker()
    dispatch_offer_checks(
        client,
        QueueDispatcher(broker.length, broker.enqueue),
        DispatchSettings.from_config({"live_dispatch": {"ebay_enabled": "true"}}),
    )
    assert broker.sent == [] and client.offer_claims == []


def test_claim_failure_is_recorded():
    class Broken(FakeClient):
        def claim_offer_checks(self, **kwargs):
            raise RuntimeError("em-products down")

    broker = Broker()
    stats = dispatch_offer_checks(
        Broken([]),
        QueueDispatcher(broker.length, broker.enqueue),
        DispatchSettings(spapi_marketplaces=("DE",)),
    )
    assert broker.sent == [] and "claim SpapiSingleItemOfferUpdate_DE" in stats.errors[0]


def test_catalog_fetches_go_to_the_bulk_catalog_queue_at_priority_0():
    client = FakeClient(rows("UK", range(1, 71)) + rows("JP", [100]))
    broker = Broker(lengths={"SpapiCatalogItemsUpdate_UK:9": 5000})
    stats = dispatch_catalog_fetches(
        client,
        QueueDispatcher(broker.length, broker.enqueue),
        DispatchSettings(spapi_marketplaces=("UK", "JP")),
        worker="d1",
    )
    sent = [(task, key, mp, len(chunk), expires) for task, key, (mp, chunk), expires in broker.sent]
    assert sent == [
        ("spapi_catalog_fill", "SpapiCatalogItemsUpdate_UK", "UK", 20, 1740),
        ("spapi_catalog_fill", "SpapiCatalogItemsUpdate_UK", "UK", 20, 1740),
        ("spapi_catalog_fill", "SpapiCatalogItemsUpdate_UK", "UK", 20, 1740),
        ("spapi_catalog_fill", "SpapiCatalogItemsUpdate_JP", "JP", 1, 1740),
    ]
    assert broker.counted == ["SpapiCatalogItemsUpdate_UK", "SpapiCatalogItemsUpdate_JP"]
    assert set(stats.as_dict()["queues"]) == {"SpapiCatalogItemsUpdate_UK", "SpapiCatalogItemsUpdate_JP"}
    assert client.catalog_claims[0] == (["UK"], 60, "d1", 1800)


def test_catalog_enqueue_failure_releases_the_rows():
    client = FakeClient(rows("UK", [1]))
    broker = Broker(fail_queues={"SpapiCatalogItemsUpdate_UK"})
    dispatch_catalog_fetches(
        client,
        QueueDispatcher(broker.length, broker.enqueue),
        DispatchSettings(spapi_marketplaces=("UK",)),
    )
    assert client.released == [
        {"id": 1, "outcome": "unknown", "release": True, "error": "enqueue failed: broker down"}
    ]


def test_zero_per_cycle_disables_a_kind():
    client = FakeClient(rows("UK", [1]))
    broker = Broker()
    stats = dispatch_catalog_fetches(
        client,
        QueueDispatcher(broker.length, broker.enqueue),
        DispatchSettings(spapi_marketplaces=("UK",), catalog_chunks_per_cycle=0),
    )
    assert broker.sent == [] and client.catalog_claims == []
    assert stats.queues["SpapiCatalogItemsUpdate_UK"]["skipped"] == "disabled"


def test_keyword_searches_go_to_the_catalog_queue_one_per_message_at_priority_1():
    client = FakeClient(rows("UK", [1, 2, 3]) + rows("JP", [9]))
    broker = Broker(lengths={"SpapiCatalogItemsUpdate_JP:1": 3})
    stats = dispatch_catalog_searches(
        client,
        QueueDispatcher(broker.length, broker.enqueue),
        DispatchSettings(spapi_marketplaces=("UK", "JP")),
        worker="d1",
    )
    assert [(task, key, [r["id"] for r in chunk], expires) for task, key, (_, chunk), expires in broker.sent] == [
        ("spapi_catalog_search", "SpapiCatalogItemsUpdate_UK:1", [1], 1080),
        ("spapi_catalog_search", "SpapiCatalogItemsUpdate_UK:1", [2], 1080),
    ]
    assert client.search_claims == [(["UK"], 2, "d1", 1800)]
    assert stats.queues["SpapiCatalogItemsUpdate_JP:1"]["skipped"] == "backlog 3"


def test_search_enqueue_failure_releases_it():
    client = FakeClient(rows("UK", [1]))
    broker = Broker(fail_queues={"SpapiCatalogItemsUpdate_UK:1"})
    dispatch_catalog_searches(
        client,
        QueueDispatcher(broker.length, broker.enqueue),
        DispatchSettings(spapi_marketplaces=("UK",)),
    )
    assert client.released == [
        {"id": 1, "outcome": "unknown", "release": True, "error": "enqueue failed: broker down"}
    ]


def test_bulk_checks_go_20_per_message_at_priority_1():
    client = FakeClient(rows("DE", range(1, 131)))
    broker = Broker(lengths={"SpapiSingleItemOfferUpdate_DE": 50, "SpapiSingleItemOfferUpdate_DE:9": 500})
    stats = dispatch_offer_checks(
        client,
        QueueDispatcher(broker.length, broker.enqueue),
        DispatchSettings(spapi_marketplaces=("DE",)),
        worker="d1",
        bulk=True,
    )
    assert [(task, key, mp, len(chunk), expires) for task, key, (mp, chunk), expires in broker.sent] == [
        ("bulk_offer_check_spapi", "SpapiSingleItemOfferUpdate_DE:1", "DE", 20, 1740)
    ] * 5
    assert client.offer_claims == [
        dict(providers=["spapi"], marketplaces=["DE"], limit=100, worker="d1", lease=1800, bulk=True)
    ]
    assert stats.queues["SpapiSingleItemOfferUpdate_DE:1"]["enqueued"] == 100


def test_bulk_fetches_go_to_priority_1_and_wait_for_their_own_backlog():
    client = FakeClient(rows("UK", range(1, 31)) + rows("JP", [100]))
    broker = Broker(lengths={"SpapiCatalogItemsUpdate_JP:1": 3})
    stats = dispatch_catalog_fetches(
        client,
        QueueDispatcher(broker.length, broker.enqueue),
        DispatchSettings(spapi_marketplaces=("UK", "JP")),
        bulk=True,
    )
    assert [(task, key, len(chunk)) for task, key, (_, chunk), _ in broker.sent] == [
        ("spapi_catalog_fill", "SpapiCatalogItemsUpdate_UK:1", 20),
        ("spapi_catalog_fill", "SpapiCatalogItemsUpdate_UK:1", 10),
    ]
    assert client.catalog_claims == [(["UK"], 100, None, 1800, ("bulk", True))]
    assert stats.queues["SpapiCatalogItemsUpdate_JP:1"]["skipped"] == "backlog 3"


def test_live_work_is_claimed_without_the_bulk_one():
    client = FakeClient([])
    dispatcher = QueueDispatcher(Broker().length, Broker().enqueue)
    settings = DispatchSettings(spapi_marketplaces=("DE",))
    dispatch_offer_checks(client, dispatcher, settings, bulk=False)
    dispatch_catalog_fetches(client, dispatcher, settings, bulk=False)
    assert client.offer_claims[0]["bulk"] is False and client.offer_claims[0]["lease"] == 600
    assert client.catalog_claims == [(["DE"], 60, None, 1800, ("bulk", False))]
