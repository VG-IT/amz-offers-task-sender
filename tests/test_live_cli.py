# -*- coding: utf-8 -*-

import importlib
import sys
import types
from unittest.mock import MagicMock, patch

import em_celery.tasks
from click.testing import CliRunner

from carts_amz_offers import live_cli as tool
from carts_amz_offers.live_dispatch import DispatchStats


def test_build_dispatcher_counts_the_priority_list_and_sends_with_expiry():
    redis_client = MagicMock()
    redis_client.llen.return_value = 4
    with patch.object(tool.redis.Redis, "from_url", return_value=redis_client), \
         patch.object(tool, "broker_connection", return_value="conn") as mock_conn, \
         patch.object(tool, "dispatch_task") as mock_dispatch:
        dispatcher = tool.build_dispatcher("redis://broker/1", low_water=3)
        assert dispatcher.queue_length("SpapiSingleItemOfferUpdate_DE", 0) == 4
        dispatcher.queue_length("SpapiSingleItemOfferUpdate_DE", 9)
        dispatcher.enqueue("live_offer_check_spapi", "SpapiSingleItemOfferUpdate_DE", ("DE", [{"id": 1}]), 540, 0)
        dispatcher.enqueue("spapi_catalog_fill", "SpapiCatalogItemsUpdate_DE", ("DE", [{"id": 2}]), 1740, 0)

    assert dispatcher.low_water == 3
    mock_conn.assert_called_once_with("redis://broker/1")
    assert [c.args for c in redis_client.llen.call_args_list] == [
        ("SpapiSingleItemOfferUpdate_DE",),
        ("SpapiSingleItemOfferUpdate_DE:9",),
    ]
    offer, catalog = mock_dispatch.call_args_list
    assert offer.args == (tool.live_offer_check_spapi,)
    assert offer.kwargs == dict(
        args=("DE", [{"id": 1}]), queue="SpapiSingleItemOfferUpdate_DE", connection="conn", priority=0, expires=540
    )
    assert catalog.args == (tool.spapi_catalog_fill,)
    assert catalog.kwargs["queue"] == "SpapiCatalogItemsUpdate_DE" and catalog.kwargs["expires"] == 1740


def _invoke(config, args=()):
    client = MagicMock()
    with patch.object(tool, "setup_cli_logging"), \
         patch.object(tool, "normalize_broker", return_value="redis://broker/1"), \
         patch.object(tool, "get_config", return_value=config), \
         patch.object(tool, "build_client", return_value=client), \
         patch.object(tool, "build_dispatcher", return_value="dispatcher") as mock_dispatcher, \
         patch.object(tool, "dispatch_offer_checks") as offers, \
         patch.object(tool, "dispatch_catalog_fetches") as catalog, \
         patch.object(tool, "dispatch_catalog_searches") as searches:
        client.order = []
        offers.side_effect = lambda *a, bulk, **k: client.order.append("offers {}".format(bulk)) or DispatchStats()
        catalog.side_effect = lambda *a, bulk, **k: client.order.append("catalog {}".format(bulk)) or DispatchStats()
        searches.side_effect = lambda *a, **k: client.order.append("searches") or DispatchStats()
        result = CliRunner().invoke(tool.dispatch_live, ["-b", "redis://broker/1", *args])
    return result, client, mock_dispatcher, offers, catalog


def test_one_cycle_dispatches_offers_and_catalog():
    config = {"live_dispatch": {"spapi_marketplaces": "de,uk", "low_water": "4"}}
    result, client, mock_dispatcher, offers, catalog = _invoke(config)

    assert result.exit_code == 0, result.output
    # Live ones first; the searches between them and the bulk ones.
    assert client.order == ["offers False", "catalog False", "searches", "offers True", "catalog True"]
    mock_dispatcher.assert_called_once_with("redis://broker/1", 4)
    (o_client, o_dispatcher, o_settings), o_kwargs = offers.call_args
    assert o_client is client and o_dispatcher == "dispatcher"
    assert o_settings.spapi_marketplaces == ("DE", "UK")
    assert o_kwargs["worker"].startswith("amz-live-dispatch@")


def test_no_catalog_flag():
    config = {"live_dispatch": {"spapi_marketplaces": "de"}}
    result, client, *_ = _invoke(config, ["--no-catalog"])
    assert result.exit_code == 0, result.output
    assert client.order == ["offers False", "searches", "offers True"]


def test_no_searches_flag():
    config = {"live_dispatch": {"spapi_marketplaces": "de"}}
    result, client, *_ = _invoke(config, ["--no-searches"])
    assert result.exit_code == 0, result.output
    assert client.order == ["offers False", "catalog False", "offers True", "catalog True"]


def test_an_em_spapi_celery_without_searches_and_bulk_checks_still_dispatches_the_rest():
    old = types.ModuleType("em_celery.tasks.live_tasks")
    old.live_offer_check_spapi = tool.live_offer_check_spapi
    old.spapi_catalog_fill = tool.spapi_catalog_fill
    try:
        with patch.dict(sys.modules, {old.__name__: old}), patch.object(em_celery.tasks, "live_tasks", old):
            importlib.reload(tool)
        result, client, *_ = _invoke({"live_dispatch": {"spapi_marketplaces": "de"}})
    finally:
        importlib.reload(tool)

    assert result.exit_code == 0, result.output
    # Not told apart: bulk checks and fetches go as live ones.
    assert client.order == ["offers None", "catalog None"]


def test_empty_marketplaces_is_an_error():
    result, _, _, offers, _ = _invoke({"live_dispatch": {}})
    assert result.exit_code != 0
    assert "spapi_marketplaces is empty" in result.output
    offers.assert_not_called()
