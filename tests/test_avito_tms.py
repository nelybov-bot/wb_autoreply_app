from app.alice.config import resolve_tms_base_url
from app.core.avito_client import chat_avito_item_id, order_item_avito_id
from app.core.avito_notify import format_chat_message, format_order_message
from app.core.avito_tms import tms_sku_from_ad_id, tms_stock_lines


def test_resolve_tms_base_url_rewrites_legacy_host():
    assert resolve_tms_base_url("") == "https://tmsdesk2.ru"
    assert resolve_tms_base_url("https://tmsdesk.ru") == "https://tmsdesk2.ru"
    assert resolve_tms_base_url("https://www.tmsdesk.ru/") == "https://tmsdesk2.ru"
    assert resolve_tms_base_url("https://tmsdesk2.ru") == "https://tmsdesk2.ru"
    assert resolve_tms_base_url("https://example.test") == "https://example.test"


def test_sku_from_ad_id_plain_and_republish():
    assert tms_sku_from_ad_id("728378") == 728378
    assert tms_sku_from_ad_id("728378-1") == 728378
    assert tms_sku_from_ad_id("728378-12") == 728378
    assert tms_sku_from_ad_id("") is None
    assert tms_sku_from_ad_id("abc") is None
    assert tms_sku_from_ad_id("728378-x") is None


def test_stock_lines():
    assert tms_stock_lines(None) == []
    assert tms_stock_lines({"sku": 728378, "stock": 5, "stock_known": True}) == [
        "Артикул TMS: 728378",
        "Остаток TMS: 5",
    ]
    assert tms_stock_lines({"sku": 728378, "stock": None, "stock_known": True}) == [
        "Артикул TMS: 728378",
        "Остаток TMS: нет данных",
    ]
    assert tms_stock_lines({"sku": 728378, "stock_known": False}) == [
        "Артикул TMS: 728378",
    ]


def test_order_item_avito_id():
    assert order_item_avito_id({"avitoId": "2799377316"}) == "2799377316"
    assert order_item_avito_id({"id": "seller-only"}) == ""


def test_chat_avito_item_id_from_context():
    chat = {
        "id": "u2i-chat",
        "context": {"type": "item", "value": {"id": 2799377316, "title": "Кеды"}},
    }
    assert chat_avito_item_id(chat) == "2799377316"
    assert chat_avito_item_id({"id": "u2i-chat"}) == ""


def test_format_order_with_tms_lines():
    order = {
        "id": "5001",
        "status": "on_confirmation",
        "createdAt": "2026-12-22T17:00:00Z",
        "prices": {"total": 1200},
        "items": [
            {"avitoId": "111", "title": "Товар А", "count": 1},
            {"avitoId": "222", "title": "Товар Б", "count": 2},
        ],
    }
    text = format_order_message(
        "Магазин",
        order,
        stock_map={
            "111": {"sku": 728378, "stock": 4, "stock_known": True},
            "222": {"sku": 100, "stock": 0, "stock_known": True},
        },
    )
    assert "Товар А" in text
    assert "Артикул TMS: 728378" in text
    assert "Остаток TMS: 4" in text
    assert "Товар Б × 2" in text
    assert "Артикул TMS: 100" in text
    assert "Остаток TMS: 0" in text


def test_format_order_without_tms_still_sends_titles():
    order = {
        "id": "5001",
        "status": "ready_to_ship",
        "prices": {"total": 500},
        "items": [{"avitoId": "111", "title": "Товар А", "count": 1}],
    }
    text = format_order_message("Магазин", order, stock_map={})
    assert "Товар А" in text
    assert "Артикул TMS" not in text
    assert "Остаток TMS" not in text


def test_format_chat_with_tms_lines():
    chat = {
        "id": "u2i-chat",
        "context": {"value": {"id": 111, "title": "Товар А"}},
        "users": [{"id": 2, "name": "Иван"}],
    }
    msg = {"type": "text", "content": {"text": "есть?"}, "author_id": 2, "direction": "in"}
    text = format_chat_message(
        "Магазин",
        chat,
        msg,
        tms_info={"sku": 728378, "stock": 7, "stock_known": True},
    )
    assert "Товар А" in text
    assert "Артикул TMS: 728378" in text
    assert "Остаток TMS: 7" in text
    assert text.index("reply текстом") < text.index("Артикул TMS: 728378")
    assert text.index("Артикул TMS: 728378") < text.index("Остаток TMS: 7")
