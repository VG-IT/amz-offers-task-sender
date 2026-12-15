# -*- coding: utf-8 -*-

from unittest.mock import patch

from click.testing import CliRunner

from carts_amz_offers import urgent_cli as tool
from carts_amz_offers.urgent_cli import offer_queue_name

US_ASIN_1 = "B00WW3LSUO"
US_ASIN_2 = "B0CV63L8RS"
UK_ASIN = "B012345678"


def _write_links(tmp_path):
    links = tmp_path / "links.txt"
    links.write_text(
        "\n".join(
            [
                "https://www.amazon.com/dp/{}".format(US_ASIN_1),
                "https://www.amazon.com/dp/{}".format(US_ASIN_2),
                "https://www.amazon.co.uk/dp/{}".format(UK_ASIN),
            ]
        ),
        encoding="utf-8",
    )
    return links


def _invoke(links_path, extra_args=()):
    with patch.object(tool, "setup_cli_logging"), \
         patch.object(tool, "normalize_broker", return_value="redis://broker/1"), \
         patch.object(tool, "broker_connection", return_value="conn") as mock_conn, \
         patch.object(tool, "dispatch_task") as mock_dispatch:
        result = CliRunner().invoke(
            tool.send_urgent_offers,
            ["-b", "redis://broker/1", "-q", "0", *extra_args, str(links_path)],
        )
    return result, mock_conn, mock_dispatch


def test_offer_queue_name_switches_on_single_item():
    assert offer_queue_name("us") == "SpapiItemOffersUpdate_US"
    assert offer_queue_name("uk", single_item=True) == "SpapiSingleItemOfferUpdate_UK"


def test_batch_mode_enqueues_chunked_batch_tasks(tmp_path):
    links = _write_links(tmp_path)
    result, mock_conn, mock_dispatch = _invoke(links)

    assert result.exit_code == 0, result.output
    mock_conn.assert_called_once_with("redis://broker/1")
    assert mock_dispatch.call_count == 2

    calls = {call.kwargs["queue"]: call for call in mock_dispatch.call_args_list}
    us_call = calls["SpapiItemOffersUpdate_US"]
    uk_call = calls["SpapiItemOffersUpdate_UK"]
    assert us_call.args[0] is tool.spapi_update_item_offers
    assert us_call.kwargs["args"] == ("us", [US_ASIN_1, US_ASIN_2], "new")
    assert us_call.kwargs["priority"] == 0
    assert uk_call.args[0] is tool.spapi_update_item_offers
    assert uk_call.kwargs["args"] == ("uk", [UK_ASIN], "new")
    assert uk_call.kwargs["connection"] == "conn"


def test_single_item_mode_enqueues_one_task_per_asin_to_single_queue(tmp_path):
    links = _write_links(tmp_path)
    result, _mock_conn, mock_dispatch = _invoke(
        links, extra_args=("--single-item", "-p", "3")
    )

    assert result.exit_code == 0, result.output
    assert mock_dispatch.call_count == 3

    sent = [
        (
            call.args[0],
            call.kwargs["args"],
            call.kwargs["queue"],
            call.kwargs["priority"],
        )
        for call in mock_dispatch.call_args_list
    ]
    # Marketplaces are processed in sorted order: uk before us.
    assert sent == [
        (
            tool.spapi_update_single_item_offer,
            ("uk", UK_ASIN, "new"),
            "SpapiSingleItemOfferUpdate_UK",
            3,
        ),
        (
            tool.spapi_update_single_item_offer,
            ("us", US_ASIN_1, "new"),
            "SpapiSingleItemOfferUpdate_US",
            3,
        ),
        (
            tool.spapi_update_single_item_offer,
            ("us", US_ASIN_2, "new"),
            "SpapiSingleItemOfferUpdate_US",
            3,
        ),
    ]


def test_invalid_links_file_exits_without_dispatch(tmp_path):
    links = tmp_path / "links.txt"
    links.write_text("not-an-asin\n", encoding="utf-8")

    result, _mock_conn, mock_dispatch = _invoke(links)

    assert result.exit_code != 0
    mock_dispatch.assert_not_called()
