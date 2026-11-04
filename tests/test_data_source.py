# -*- coding: utf-8 -*-

import json
from pathlib import Path
from unittest.mock import MagicMock, patch

import click
import pytest

from carts_amz_offers.data_source import (
    CartFileDataSource,
    ProductSourcesPgDataSource,
    SeedFileDataSource,
    build_pg_dsn,
)
from carts_amz_offers.offers_update_run_stats import OffersUpdateRunStats, TierRunStats
from carts_amz_offers.priority_tiers import (
    PRIORITY_BY_TIER,
    TIER_ADS,
    TIER_CART,
    TIER_CATALOG,
    MissingOfferTtlConfigError,
    load_marketplace_tier_ttls,
)
from carts_amz_offers.sender import CartAmzOffersUpdateTaskSender, seen_asins_redis_key
from em_celery.scheduling.priority import PRIORITY_NORMAL


def _mock_redis_claim_set():
    """In-memory Redis stand-in for SADD-based ASIN claiming."""
    claimed = set()

    def sadd(_key, asin):
        if asin in claimed:
            return 0
        claimed.add(asin)
        return 1

    client = MagicMock()
    pipe = MagicMock()
    pending = []

    def pipe_sadd(_key, asin):
        pending.append(asin)

    def pipe_execute():
        results = [sadd(_key=None, asin=a) for a in pending]
        pending.clear()
        return results

    pipe.sadd.side_effect = pipe_sadd
    pipe.execute.side_effect = pipe_execute
    client.pipeline.return_value = pipe
    client.sadd.side_effect = sadd
    client.claimed = claimed
    return client


def test_seed_file_data_source_reads_json_products(tmp_path):
    seed_file = tmp_path / "amz_us.txt"
    product = {"source_product_id": "B012345678", "title": "Test"}
    seed_file.write_text("key1\t{}\n".format(json.dumps(product)), encoding="utf-8")

    data_source = SeedFileDataSource(seed_file)
    products = list(data_source.get_amz_products("us"))

    assert len(products) == 1
    assert products[0]["source_product_id"] == "B012345678"


def test_cart_file_data_source_alias(tmp_path):
    seed_file = tmp_path / "amz_us.txt"
    product = {"source_product_id": "B012345678"}
    seed_file.write_text("key1\t{}\n".format(json.dumps(product)), encoding="utf-8")

    assert CartFileDataSource(seed_file) is not None


def test_build_pg_dsn_from_config():
    dsn = build_pg_dsn(
        {
            "host": "34.23.69.165",
            "port": "5432",
            "user": "product_sourcing",
            "password": "secret",
            "name": "em-catalog",
        }
    )
    assert "host=34.23.69.165" in dsn
    assert "dbname=em-catalog" in dsn


def test_product_sources_pg_data_source_yields_rows():
    rows = [("AMZ_US", "B012345678"), ("AMZ_US", "B087654321")]
    cursor = MagicMock()
    cursor.__iter__ = MagicMock(return_value=iter(rows))
    cursor_cm = MagicMock()
    cursor_cm.__enter__ = MagicMock(return_value=cursor)
    cursor_cm.__exit__ = MagicMock(return_value=False)

    conn = MagicMock()
    conn.cursor.return_value = cursor_cm
    conn_cm = MagicMock()
    conn_cm.__enter__ = MagicMock(return_value=conn)
    conn_cm.__exit__ = MagicMock(return_value=False)

    data_source = ProductSourcesPgDataSource(
        {
            "host": "localhost",
            "user": "u",
            "password": "p",
            "name": "db",
            "product_sources_table": "product_sources",
        }
    )

    with patch("carts_amz_offers.data_source.psycopg.connect", return_value=conn_cm):
        products = list(data_source.get_amz_products("us"))

    assert products == [
        {"source": "AMZ_US", "source_product_id": "B012345678"},
        {"source": "AMZ_US", "source_product_id": "B087654321"},
    ]
    cursor.execute.assert_called_once()
    assert cursor.execute.call_args.args[1] == ("AMZ_US",)


def test_priority_tiers_order():
    assert PRIORITY_BY_TIER[TIER_CART] == 3
    assert PRIORITY_BY_TIER[TIER_ADS] == PRIORITY_NORMAL
    assert PRIORITY_BY_TIER[TIER_CATALOG] == 8
    # Redis Celery: lower number = higher priority (0 critical … 9 bulk).
    assert PRIORITY_BY_TIER[TIER_CART] < PRIORITY_BY_TIER[TIER_ADS] < PRIORITY_BY_TIER[TIER_CATALOG]


def test_load_marketplace_tier_ttls_from_offer_filter():
    config = {
        "amz.offer.filter.ae": {
            "expire_hour": "120",
            "cart_expire_hour": "6",
            "ads_expire_hour": "12",
        }
    }
    ttls = load_marketplace_tier_ttls(config, "AE")
    assert ttls == {TIER_CART: 6, TIER_ADS: 12, TIER_CATALOG: 120}


def test_load_marketplace_tier_ttls_requires_cart_ads_keys():
    config = {"amz.offer.filter.us": {"expire_hour": "180"}}
    try:
        load_marketplace_tier_ttls(config, "us")
        assert False, "expected MissingOfferTtlConfigError"
    except MissingOfferTtlConfigError as exc:
        assert "cart_expire_hour" in str(exc)


def test_load_marketplace_tier_ttls_requires_section():
    try:
        load_marketplace_tier_ttls({}, "FR")
        assert False, "expected MissingOfferTtlConfigError"
    except MissingOfferTtlConfigError as exc:
        assert "amz.offer.filter.fr" in str(exc)


def test_apply_catalog_min_fetch_age_days_overrides_only_catalog():
    from carts_amz_offers.priority_tiers import (
        TIER_ADS,
        TIER_CART,
        TIER_CATALOG,
        apply_catalog_min_fetch_age_days,
    )

    ttls = {
        "US": {TIER_CART: 24, TIER_ADS: 48, TIER_CATALOG: 120},
        "DE": {TIER_CART: 12, TIER_ADS: 36, TIER_CATALOG: 96},
    }

    apply_catalog_min_fetch_age_days(ttls, 3)

    assert ttls["US"][TIER_CATALOG] == 72
    assert ttls["DE"][TIER_CATALOG] == 72
    assert ttls["US"][TIER_CART] == 24
    assert ttls["US"][TIER_ADS] == 48


def test_apply_catalog_min_fetch_age_days_zero_keeps_config():
    from carts_amz_offers.priority_tiers import (
        TIER_ADS,
        TIER_CART,
        TIER_CATALOG,
        apply_catalog_min_fetch_age_days,
    )

    original = {TIER_CART: 24, TIER_ADS: 48, TIER_CATALOG: 120}
    for disabled in (0, 0.0, None):
        ttls = {"US": dict(original)}
        apply_catalog_min_fetch_age_days(ttls, disabled)
        assert ttls["US"] == original


def test_cli_exposes_min_fetch_age_days_option():
    from click.testing import CliRunner

    from carts_amz_offers.cli import feed_seeds

    result = CliRunner().invoke(feed_seeds, ["--help"])

    assert result.exit_code == 0
    assert "--min-fetch-age-days" in result.output
    assert "3.0" in result.output


def test_resolve_tiers_defaults_to_all_in_phase_order():
    from carts_amz_offers.priority_tiers import (
        ALL_TIERS,
        TIER_ADS,
        TIER_CART,
        TIER_CATALOG,
        resolve_tiers,
    )

    assert resolve_tiers(()) == [TIER_CART, TIER_ADS, TIER_CATALOG]
    assert resolve_tiers(None) == list(ALL_TIERS)
    assert resolve_tiers(("catalog", "cart")) == [TIER_CART, TIER_CATALOG]
    assert resolve_tiers(("CATALOG",)) == [TIER_CATALOG]


def test_resolve_tiers_rejects_unknown():
    import pytest as _pytest

    from carts_amz_offers.priority_tiers import resolve_tiers

    with _pytest.raises(ValueError, match="Unknown tier"):
        resolve_tiers(("bulk",))


def test_load_marketplace_tier_ttls_requires_only_selected_tiers():
    from carts_amz_offers.priority_tiers import TIER_CATALOG, load_marketplace_tier_ttls

    config = {
        "amz.offer.filter.us": {"expire_hour": "120"},
    }

    assert load_marketplace_tier_ttls(config, "US", [TIER_CATALOG]) == {TIER_CATALOG: 120}


def test_clear_marketplace_offer_queue_deletes_priority_keys():
    from carts_amz_offers.sender import clear_marketplace_offer_queue

    client = MagicMock()
    client.llen.side_effect = [3, 0, 0, 0, 0, 0, 0, 0, 0, 0]

    with patch("carts_amz_offers.sender.redis.Redis.from_url", return_value=client):
        depth = clear_marketplace_offer_queue("redis://127.0.0.1:6379/0", "us")

    assert depth == 3
    deleted = {call.args[0] for call in client.delete.call_args_list}
    assert "SpapiItemOffersUpdate_US" in deleted
    assert "SpapiItemOffersUpdate_US:5" in deleted
    assert "SpapiItemOffersUpdate_US:9" in deleted
    assert seen_asins_redis_key("us") in deleted


def test_sender_deduplicates_lower_priority_tiers():
    cart_source = MagicMock()
    cart_source.get_amz_products.return_value = [
        {"source_product_id": "B012345678"},
    ]
    ads_source = MagicMock()
    ads_source.get_amz_products.return_value = [
        {"source_product_id": "B012345678"},
        {"source_product_id": "B087654321"},
    ]
    catalog_source = MagicMock()
    catalog_source.get_amz_products.return_value = [
        {"source_product_id": "B087654321"},
        {"source_product_id": "B099999999"},
    ]

    tiers = [
        ("cart", cart_source, 3),
        ("ads", ads_source, PRIORITY_NORMAL),
        ("catalog", catalog_source, 8),
    ]

    redis_client = _mock_redis_claim_set()
    with patch(
        "carts_amz_offers.sender.redis.Redis.from_url", return_value=redis_client
    ), patch(
        "carts_amz_offers.sender.broker_connection", return_value=MagicMock()
    ), patch(
        "carts_amz_offers.sender.get_offer_service", return_value=MagicMock()
    ):
        sender = CartAmzOffersUpdateTaskSender(
            tiers,
            broker_url="redis://127.0.0.1:6379/0",
            qps=0,
            marketplace="us",
            condition="new",
            ttl=24,
            force=True,
        )
        sender.process_products = MagicMock(side_effect=lambda asins, priority: len(asins))
        sender.tasks_cnt = MagicMock(return_value=0)

        stats = sender.run()

    assert stats.tier_stats["cart"].seed_cnt == 1
    assert stats.tier_stats["ads"].seed_cnt == 1
    assert stats.tier_stats["ads"].dedup_cnt == 1
    assert stats.tier_stats["catalog"].seed_cnt == 1
    assert stats.tier_stats["catalog"].dedup_cnt == 1
    assert sender.process_products.call_args_list[0].args[1] == 3
    assert sender.process_products.call_args_list[1].args[1] == PRIORITY_NORMAL
    assert sender.process_products.call_args_list[2].args[1] == 8
    assert redis_client.claimed == {"B012345678", "B087654321", "B099999999"}


def test_sender_deduplicates_across_phased_runs():
    """CLI runs cart → ads → catalog as separate phases sharing Redis seen set."""
    total = OffersUpdateRunStats()
    redis_client = _mock_redis_claim_set()

    cart_source = MagicMock()
    cart_source.get_amz_products.return_value = [
        {"source_product_id": "B012345678"},
    ]
    ads_source = MagicMock()
    ads_source.get_amz_products.return_value = [
        {"source_product_id": "B012345678"},
        {"source_product_id": "B087654321"},
    ]

    with patch(
        "carts_amz_offers.sender.redis.Redis.from_url", return_value=redis_client
    ), patch(
        "carts_amz_offers.sender.broker_connection", return_value=MagicMock()
    ), patch(
        "carts_amz_offers.sender.get_offer_service", return_value=MagicMock()
    ):
        for tier_name, source, priority in [
            ("cart", cart_source, 3),
            ("ads", ads_source, PRIORITY_NORMAL),
        ]:
            sender = CartAmzOffersUpdateTaskSender(
                [(tier_name, source, priority)],
                broker_url="redis://127.0.0.1:6379/0",
                qps=0,
                marketplace="us",
                condition="new",
                ttl=24,
                force=True,
            )
            sender.process_products = MagicMock(side_effect=lambda asins, p: len(asins))
            sender.tasks_cnt = MagicMock(return_value=0)
            total.merge(sender.run())

    assert total.tier_stats["cart"].seed_cnt == 1
    assert total.tier_stats["ads"].seed_cnt == 1
    assert total.tier_stats["ads"].dedup_cnt == 1
    assert redis_client.claimed == {"B012345678", "B087654321"}


def test_offers_update_run_stats_serializes_tier_stats():
    stats = OffersUpdateRunStats(
        tier_stats={
            "cart": TierRunStats(seed_cnt=10, queued_cnt=3),
        }
    )
    payload = stats.to_dict()
    assert payload["tier_stats"]["cart"]["seed_cnt"] == 10


def test_tier_phases_order():
    from carts_amz_offers.cli import TIER_PHASES

    assert TIER_PHASES == (TIER_CART, TIER_ADS, TIER_CATALOG)


def test_save_offers_update_metrics_keeps_ttl_days_scalar():
    """Existing ES mapping has ttl_days as long; dict must go in ttl_by_tier only."""
    from carts_amz_offers.offers_update_metrics import save_offers_update_metrics

    service = MagicMock()
    start = end = __import__("datetime").datetime(2026, 7, 11, 12, 0, 0)
    ttl = {"cart": 12, "ads": 48, "catalog": 120}

    with patch(
        "carts_amz_offers.offers_update_metrics.get_product_service",
        return_value=service,
    ):
        save_offers_update_metrics(
            platform="amz",
            marketplace="ae",
            stats=OffersUpdateRunStats(seed_cnt=1, queued_cnt=1),
            start_time=start,
            end_time=end,
            ttl=ttl,
            source="amz_offers_update",
            index_name="amz_offers_update_metrics_ae",
        )

    doc = service.save_products.call_args.args[1][0]
    assert doc["ttl_days"] == 120
    assert doc["ttl_by_tier"] == ttl
    assert not isinstance(doc["ttl_days"], dict)


def test_resolve_marketplaces_defaults_to_all():
    from carts_amz_offers.cli import MARKETPLACES, resolve_marketplaces

    assert resolve_marketplaces(()) == list(MARKETPLACES)
    assert resolve_marketplaces(None) == list(MARKETPLACES)
    assert "AU" in MARKETPLACES
    assert "ES" in MARKETPLACES
    assert "SG" in MARKETPLACES
    assert "TR" in MARKETPLACES
    assert len(MARKETPLACES) == 18


def test_resolve_marketplaces_normalizes_and_dedupes():
    from carts_amz_offers.cli import resolve_marketplaces

    assert resolve_marketplaces(("us", "CA")) == ["US", "CA"]
    assert resolve_marketplaces(("US,ca", "DE")) == ["US", "CA", "DE"]
    assert resolve_marketplaces(("us us", "US")) == ["US"]


def test_resolve_marketplaces_rejects_unknown():
    from carts_amz_offers.cli import resolve_marketplaces

    with pytest.raises(click.ClickException, match="Unknown marketplace"):
        resolve_marketplaces(("ZZ",))


def test_resolve_marketplaces_rejects_empty_tokens():
    from carts_amz_offers.cli import resolve_marketplaces

    with pytest.raises(click.ClickException, match="No marketplaces selected"):
        resolve_marketplaces((",", "  "))


def test_sender_log_basename_per_marketplace():
    from carts_amz_offers.cli import MARKETPLACES, _sender_log_basename

    assert _sender_log_basename(["DE"]) == "amz_offers_update_task_sender_de.log"
    assert _sender_log_basename(["US", "CA"]) == "amz_offers_update_task_sender.log"
    assert _sender_log_basename(list(MARKETPLACES)) == "amz_offers_update_task_sender.log"
