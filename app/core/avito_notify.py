"""
Avito → Telegram: новые заказы и входящие сообщения.

Опрос активных магазинов marketplace=avito.
Первый прогон только засевает seen-id (без спама).
"""
from __future__ import annotations

import asyncio
import datetime as dt
import json
import logging
import time
from typing import Any, Optional
from zoneinfo import ZoneInfo

from app.db import Database, Store

MSK = ZoneInfo("Europe/Moscow")

from .avito_client import (
    AvitoClient,
    chat_avito_item_id,
    chat_buyer_name,
    chat_id_of,
    chat_item_title,
    chat_last_message,
    message_id_of,
    message_image_url,
    message_text_preview,
    order_display_id,
    order_item_avito_id,
    order_item_titles,
    order_items_list,
    order_total_rub,
    parse_cpa_balance,
)
from .avito_tms import lookup_tms_by_avito_ids, tms_stock_lines
from .net import HttpStatusError
from .telegram_notify import (
    download_url_bytes,
    escape_tg_html,
    normalize_telegram_chat_id,
    send_telegram_message,
    send_telegram_photo,
)

log = logging.getLogger("avito_notify")

SETTING_ENABLED = "avito_notify_enabled"
SETTING_ORDERS = "avito_orders_notify_enabled"
SETTING_MESSAGES = "avito_messages_notify_enabled"
SETTING_CHAT_ID = "avito_notify_telegram_chat_id"
SETTING_SEEN = "avito_notify_seen_json"
SETTING_LAST_CHECK = "avito_notify_last_check"
SETTING_REPLY_MAP = "avito_tg_reply_map_json"
SETTING_BALANCE_ENABLED = "avito_balance_notify_enabled"
SETTING_BALANCE_THRESHOLD = "avito_balance_threshold"
SETTING_BALANCE_DAILY_TIME = "avito_balance_daily_time"
SETTING_BALANCE_STATE = "avito_balance_state_json"

DEFAULT_BALANCE_THRESHOLD = 1000.0
DEFAULT_BALANCE_DAILY_TIME = "14:00"  # МСК HH:MM
# Ежедневный дайджест CPA-баланса (МСК), ключ в state: _daily.sent_date = YYYY-MM-DD
_DAILY_STATE_KEY = "_daily"
# Как часто дергаем CPA API (не чаще раза в час). Уведомления при этом не спамим.
BALANCE_POLL_SECONDS = 3600

# Новые заказы, требующие внимания продавца.
ORDER_WATCH_STATUSES = ("on_confirmation", "ready_to_ship")

# Окно выборки заказов (сек) — 14 дней.
ORDERS_LOOKBACK_SEC = 14 * 24 * 3600

# Сколько id держим в seen-словарях на магазин.
_MAX_SEEN_ORDERS = 400
_MAX_SEEN_MESSAGES = 600
_MAX_REPLY_MAP = 250
_MAX_NEW_MSGS_PER_CHAT = 10
_MSG_FETCH_LIMIT = 20
# Если курсор «потерялся» (уехал за окно fetch) или чат увидели впервые —
# в TG уходят только свежие сообщения, иначе будет спам старой историей.
MESSAGE_NOTIFY_MAX_AGE_SEC = 6 * 3600

POLL_SECONDS = 90


def notify_enabled(db: Database) -> bool:
    return (db.get_setting(SETTING_ENABLED) or "0").strip() == "1"


def orders_notify_enabled(db: Database) -> bool:
    # По умолчанию вкл., если общий флаг включён.
    raw = (db.get_setting(SETTING_ORDERS) or "").strip()
    if raw == "":
        return True
    return raw == "1"


def messages_notify_enabled(db: Database) -> bool:
    raw = (db.get_setting(SETTING_MESSAGES) or "").strip()
    if raw == "":
        return True
    return raw == "1"


def balance_notify_enabled(db: Database) -> bool:
    raw = (db.get_setting(SETTING_BALANCE_ENABLED) or "").strip()
    if raw == "":
        return True
    return raw == "1"


def balance_threshold_rub(db: Database) -> float:
    raw = (db.get_setting(SETTING_BALANCE_THRESHOLD) or "").strip()
    if not raw:
        return DEFAULT_BALANCE_THRESHOLD
    try:
        val = float(raw.replace(",", ".").replace(" ", ""))
    except (TypeError, ValueError):
        return DEFAULT_BALANCE_THRESHOLD
    return max(0.0, val)


def parse_daily_time_msk(raw: str) -> tuple[int, int]:
    """HH:MM → (hour, minute). Битый ввод → 14:00."""
    s = (raw or "").strip().replace(".", ":").replace(",", ":")
    if not s:
        s = DEFAULT_BALANCE_DAILY_TIME
    parts = s.split(":")
    try:
        hh = int(parts[0])
        mm = int(parts[1]) if len(parts) > 1 else 0
    except (TypeError, ValueError):
        return 14, 0
    if not (0 <= hh <= 23 and 0 <= mm <= 59):
        return 14, 0
    return hh, mm


def balance_daily_time_msk(db: Database) -> tuple[int, int]:
    return parse_daily_time_msk(db.get_setting(SETTING_BALANCE_DAILY_TIME) or DEFAULT_BALANCE_DAILY_TIME)


def _load_balance_state(db: Database) -> dict[str, Any]:
    raw = (db.get_setting(SETTING_BALANCE_STATE) or "").strip()
    if not raw:
        return {}
    try:
        data = json.loads(raw)
        return data if isinstance(data, dict) else {}
    except Exception:
        return {}


def _save_balance_state(db: Database, data: dict[str, Any]) -> None:
    db.set_setting(SETTING_BALANCE_STATE, json.dumps(data, ensure_ascii=False))


def _load_seen(db: Database) -> dict[str, Any]:
    raw = (db.get_setting(SETTING_SEEN) or "").strip()
    if not raw:
        return {}
    try:
        data = json.loads(raw)
        return data if isinstance(data, dict) else {}
    except Exception:
        return {}


def _save_seen(db: Database, data: dict[str, Any]) -> None:
    db.set_setting(SETTING_SEEN, json.dumps(data, ensure_ascii=False))


def _store_bucket(seen: dict[str, Any], store_id: int) -> dict[str, Any]:
    key = str(int(store_id))
    bucket = seen.get(key)
    if not isinstance(bucket, dict):
        bucket = {"orders": [], "messages": {}, "seeded": False}
        seen[key] = bucket
    if not isinstance(bucket.get("orders"), list):
        bucket["orders"] = []
    if not isinstance(bucket.get("messages"), dict):
        bucket["messages"] = {}
    return bucket


def _trim_list(ids: list, limit: int) -> list:
    if len(ids) <= limit:
        return ids
    return ids[-limit:]


def _trim_dict(d: dict, limit: int) -> dict:
    if len(d) <= limit:
        return d
    # Оставляем последние по порядку вставки (Py3.7+).
    keys = list(d.keys())[-limit:]
    return {k: d[k] for k in keys}


def _msg_author_id(msg: dict) -> Optional[int]:
    raw = msg.get("author_id")
    if raw is None:
        raw = msg.get("authorId")
    try:
        return int(raw) if raw is not None else None
    except (TypeError, ValueError):
        return None


def _stable_message_id(chat_id: str, msg: dict) -> str:
    mid = message_id_of(msg)
    if mid:
        return mid
    created = msg.get("created") or msg.get("created_at") or ""
    return f"{chat_id}:{created}:{message_text_preview(msg, max_len=40)}"


def _msg_created_ts(msg: dict) -> int:
    raw = msg.get("created") if isinstance(msg, dict) else None
    if raw is None and isinstance(msg, dict):
        raw = msg.get("created_at")
    try:
        ts = int(raw)
    except (TypeError, ValueError):
        return 0
    # Avito обычно отдаёт unix-секунды; на всякий случай отсечём миллисекунды.
    if ts > 10_000_000_000:
        ts //= 1000
    return ts if ts > 0 else 0


def _msg_is_recent(msg: dict, *, now_ts: Optional[int] = None, max_age_sec: int = MESSAGE_NOTIFY_MAX_AGE_SEC) -> bool:
    created = _msg_created_ts(msg)
    if created <= 0:
        return False
    now = int(now_ts if now_ts is not None else time.time())
    return (now - created) <= int(max_age_sec)


def _is_incoming_buyer_message(msg: dict, our_user_id: Optional[int]) -> bool:
    if not isinstance(msg, dict):
        return False
    mtype = str(msg.get("type") or "").strip().lower()
    if mtype in ("system", "deleted"):
        return False
    direction = str(msg.get("direction") or "").strip().lower()
    if direction in ("out", "outgoing"):
        return False
    author = _msg_author_id(msg)
    try:
        if our_user_id is not None and author is not None and int(author) == int(our_user_id):
            return False
    except (TypeError, ValueError):
        pass
    return True


def _newest_first(msgs: list[dict]) -> list[dict]:
    if len(msgs) < 2:
        return list(msgs)
    c0 = msgs[0].get("created") or msgs[0].get("created_at") or 0
    c1 = msgs[-1].get("created") or msgs[-1].get("created_at") or 0
    try:
        n0, n1 = int(c0), int(c1)
    except (TypeError, ValueError):
        return list(msgs)
    if n0 and n1 and n0 < n1:
        return list(reversed(msgs))
    return list(msgs)


def _active_reply_chats(db: Database, store_id: int) -> set[str]:
    out: set[str] = set()
    for row in _load_reply_map(db).values():
        if not isinstance(row, dict):
            continue
        try:
            if int(row.get("store_id") or 0) != int(store_id):
                continue
        except (TypeError, ValueError):
            continue
        cid = str(row.get("avito_chat_id") or "").strip()
        if cid:
            out.add(cid)
    return out


def _mark_chat_seen(db: Database, store_id: int, avito_chat_id: str, message_id: str) -> None:
    cid = (avito_chat_id or "").strip()
    mid = (message_id or "").strip()
    if not cid or not mid:
        return
    seen = _load_seen(db)
    bucket = _store_bucket(seen, int(store_id))
    msg_map = bucket.get("messages")
    if not isinstance(msg_map, dict):
        msg_map = {}
        bucket["messages"] = msg_map
    msg_map[cid] = mid
    bucket["messages"] = _trim_dict(msg_map, _MAX_SEEN_MESSAGES)
    _save_seen(db, seen)


def _avito_stores(db: Database) -> list[Store]:
    return [
        s
        for s in db.list_stores()
        if (s.marketplace or "").strip().lower() == "avito" and bool(s.active)
    ]


def _client_for_store(store: Store) -> AvitoClient:
    return AvitoClient(
        client_id=store.client_id or "",
        client_secret=store.api_key or "",
        user_id=store.business_id,
    )


async def _ensure_user_id(db: Database, store: Store, client: AvitoClient) -> int:
    if store.business_id:
        return int(store.business_id)
    uid = await client.resolve_user_id()
    try:
        db.update_store(
            int(store.id),
            store.name,
            store.api_key,
            bool(store.active),
            business_id=int(uid),
            client_id=store.client_id or "",
        )
        log.info("avito store=%s cached user_id=%s", store.id, uid)
    except Exception:
        log.exception("avito store=%s failed to cache user_id", store.id)
    return int(uid)


_ORDER_STATUS_RU = {
    "on_confirmation": "ожидает подтверждения",
    "ready_to_ship": "ждёт отправки",
    "in_transit": "в пути",
    "canceled": "отменён",
    "cancelled": "отменён",
    "delivered": "доставлен",
    "on_return": "на возврате",
    "in_dispute": "открыт спор",
    "closed": "закрыт",
    "confirming": "ожидает подтверждения",
}


def _order_status_ru(raw: str) -> str:
    key = (raw or "").strip().lower()
    return _ORDER_STATUS_RU.get(key) or (raw.strip() if raw else "—")


def _fmt_created_short(raw: str) -> str:
    """2026-08-13T15:40:00Z → 13.08 15:40 (как есть, без TZ-магии)."""
    s = (raw or "").strip()
    if not s:
        return ""
    try:
        # RFC3339 / ISO
        body = s.replace("Z", "+00:00")
        # обрежем микросекунды если мешают
        if "." in body and "+" in body[body.find("T"):]:
            pass
        from datetime import datetime

        dt = datetime.fromisoformat(body)
        return dt.strftime("%d.%m %H:%M")
    except Exception:
        return s[:16].replace("T", " ")


def _order_item_block(item: dict, stock_map: Optional[dict[str, Any]] = None) -> list[str]:
    title = escape_tg_html(str(item.get("title") or "").strip() or "Без названия")
    count_raw = item.get("count")
    try:
        count = int(count_raw) if count_raw is not None else 1
    except (TypeError, ValueError):
        count = 1
    head = f"📦 {title}"
    if count > 1:
        head += f" × {count}"
    return [head]


def _order_tms_footer(items: list[dict], stock_map: Optional[dict[str, Any]] = None) -> list[str]:
    """Артикул и остаток TMS — в самом низу уведомления о заказе."""
    blocks: list[list[str]] = []
    multi = len(items) > 1
    for item in items:
        aid = order_item_avito_id(item)
        info = (stock_map or {}).get(aid) if aid else None
        tms_lines = tms_stock_lines(info if isinstance(info, dict) else None)
        if not tms_lines:
            continue
        block: list[str] = []
        if multi:
            title = escape_tg_html(str(item.get("title") or "").strip() or "Без названия")
            block.append(title)
        for raw in tms_lines:
            block.append(escape_tg_html(raw))
        blocks.append(block)
    if not blocks:
        return []
    out = [""]
    for i, block in enumerate(blocks):
        if i:
            out.append("")
        out.extend(block)
    return out


def format_order_message(
    store_name: str,
    order: dict,
    *,
    stock_map: Optional[dict[str, Any]] = None,
) -> str:
    oid = escape_tg_html(order_display_id(order) or "?")
    status = escape_tg_html(_order_status_ru(str(order.get("status") or "")))
    total = escape_tg_html(order_total_rub(order))
    created = _fmt_created_short(str(order.get("createdAt") or ""))
    store = escape_tg_html(store_name or "Avito")
    items = order_items_list(order)
    lines = [
        "🛒 <b>Новый заказ · Avito</b>",
        f"🏪 <b>{store}</b>",
        "",
    ]
    if items:
        for i, item in enumerate(items):
            if i:
                lines.append("")
            lines.extend(_order_item_block(item, stock_map))
    else:
        lines.append(f"📦 {escape_tg_html(order_item_titles(order))}")
    lines.append("")
    lines.extend(
        [
            f"💰 <b>{total}</b>",
            f"📌 {status}",
        ]
    )
    if created:
        lines.append(f"🕒 {escape_tg_html(created)}")
    lines.append(f"🧾 № <code>{oid}</code>")
    lines.extend(_order_tms_footer(items, stock_map))
    return "\n".join(lines)


def format_unified_card(
    *,
    store_name: str,
    item_title: str,
    buyer_name: str,
    buyer_text: str,
    tms_info: Optional[dict[str, Any]] = None,
) -> str:
    """Карточка входящего Avito-сообщения в Telegram (без ИИ)."""
    store = escape_tg_html(store_name or "Avito")
    item = escape_tg_html((item_title or "").strip() or "Без названия")
    buyer_s = escape_tg_html(buyer_name or "Покупатель")
    buyer = escape_tg_html((buyer_text or "").strip()[:280] or "…")
    lines = [
        f"<b>Avito</b>  ·  {store}",
        "",
        f"<b>{item}</b>",
        buyer_s,
        "",
        f"<blockquote>{buyer}</blockquote>",
        "",
        "<i>reply текстом или фото → уйдёт в Avito</i>",
    ]
    tms_lines = tms_stock_lines(tms_info)
    if tms_lines:
        lines.append("")
        for raw in tms_lines:
            lines.append(escape_tg_html(raw))
    return "\n".join(lines)


def format_chat_message(
    store_name: str,
    chat: dict,
    msg: dict,
    *,
    our_user_id: Optional[int] = None,
    tms_info: Optional[dict[str, Any]] = None,
) -> str:
    author = msg.get("author_id")
    if author is None:
        author = msg.get("authorId")
    buyer = chat_buyer_name(chat, author_id=author, our_user_id=our_user_id) or "Покупатель"
    item = chat_item_title(chat)
    preview_raw = message_text_preview(msg) or ""
    mtype = str(msg.get("type") or "").strip().lower()
    if mtype == "image":
        buyer_text = "фото"
    elif mtype == "voice":
        buyer_text = "голосовое"
    elif mtype == "call":
        buyer_text = "звонок"
    elif preview_raw and preview_raw != "—":
        buyer_text = preview_raw
    else:
        buyer_text = preview_raw or "…"
    return format_unified_card(
        store_name=store_name,
        item_title=item,
        buyer_name=buyer,
        buyer_text=buyer_text,
        tms_info=tms_info,
    )


def format_chat_photo_caption(
    store_name: str,
    chat: dict,
    msg: dict,
    *,
    our_user_id: Optional[int] = None,
    tms_info: Optional[dict[str, Any]] = None,
) -> str:
    """Подпись к фото в Telegram (без плейсхолдера «фото»)."""
    store = escape_tg_html(store_name or "Avito")
    item = escape_tg_html(chat_item_title(chat) or "Без названия")
    author = msg.get("author_id")
    if author is None:
        author = msg.get("authorId")
    buyer = chat_buyer_name(chat, author_id=author, our_user_id=our_user_id)
    buyer_s = escape_tg_html(buyer) if buyer else "Покупатель"
    lines = [
        f"<b>Avito</b>  ·  {store}",
        "",
        f"<b>{item}</b>",
        buyer_s,
        "",
        "<i>reply текстом или фото → уйдёт в Avito</i>",
    ]
    tms_lines = tms_stock_lines(tms_info)
    if tms_lines:
        lines.append("")
        for raw in tms_lines:
            lines.append(escape_tg_html(raw))
    return "\n".join(lines)


def _fmt_rub(total: float) -> str:
    return f"{float(total):,.0f}".replace(",", " ") + " ₽"


def _rub_kopecks_parts(total_rub: float) -> tuple[int, int]:
    kopeks_total = int(round(float(total_rub) * 100))
    if kopeks_total < 0:
        kopeks_total = 0
    return kopeks_total // 100, kopeks_total % 100


def format_rub_kopecks_ru(total_rub: float) -> str:
    """«4898 рублей 30 копеек»."""
    rub, kop = _rub_kopecks_parts(total_rub)
    return f"{rub} рублей {kop} копеек"


def format_balance_low_message(store_name: str, *, total: float) -> str:
    store = escape_tg_html(store_name or "Avito")
    amount = escape_tg_html(_fmt_rub(total))
    return (
        "⚠️ <b>Критический баланс — нужно пополнение</b>\n"
        f"{store}: {amount}"
    )


def format_balance_daily_message(rows: list[tuple[str, float]], *, when: Optional[dt.datetime] = None) -> str:
    """Ежедневный отчёт по CPA-балансам магазинов."""
    now = when or dt.datetime.now(MSK)
    stamp = now.strftime("%d.%m.%Y")
    lines = [f"💰 <b>Баланс Avito (CPA)</b> · {escape_tg_html(stamp)}"]
    if not rows:
        lines.append("нет данных")
    else:
        for name, total in rows:
            store = escape_tg_html(name or "Avito")
            lines.append(f"{store}: {escape_tg_html(format_rub_kopecks_ru(total))}")
    return "\n".join(lines)


def format_balance_test_message(rows: list[tuple[str, float]]) -> str:
    """Тестовое уведомление с рублями и копейками."""
    if not rows:
        return "Тестовое сообщение: Баланс недоступен"
    if len(rows) == 1:
        _name, total = rows[0]
        return f"Тестовое сообщение: Баланс {format_rub_kopecks_ru(total)}"
    lines = ["Тестовое сообщение:"]
    for name, total in rows:
        store = name or "Avito"
        lines.append(f"{store}: Баланс {format_rub_kopecks_ru(total)}")
    return "\n".join(lines)


def _msk_today() -> str:
    return dt.datetime.now(MSK).strftime("%Y-%m-%d")


def _daily_digest_due(
    state: dict[str, Any],
    *,
    hour: int = 14,
    minute: int = 0,
) -> bool:
    """True, если после HH:MM МСК ещё не слали дайджест за сегодня."""
    now = dt.datetime.now(MSK)
    if (int(now.hour), int(now.minute)) < (int(hour), int(minute)):
        return False
    raw = state.get(_DAILY_STATE_KEY)
    sent = ""
    if isinstance(raw, dict):
        sent = str(raw.get("sent_date") or "").strip()
    return sent != _msk_today()


def _mark_daily_sent(state: dict[str, Any]) -> None:
    state[_DAILY_STATE_KEY] = {
        "sent_date": _msk_today(),
        "sent_at": int(time.time()),
    }


def _balance_poll_due(state: dict[str, Any], store_id: int, *, now_ts: Optional[float] = None) -> bool:
    """True, если магазин не проверяли ≥ BALANCE_POLL_SECONDS (или ещё никогда)."""
    now = int(now_ts if now_ts is not None else time.time())
    row = state.get(str(int(store_id)))
    if not isinstance(row, dict):
        return True
    try:
        last = int(row.get("last_check") or 0)
    except (TypeError, ValueError):
        last = 0
    if last <= 0:
        return True
    return (now - last) >= int(BALANCE_POLL_SECONDS)


def _store_last_total(state: dict[str, Any], store_id: int) -> Optional[float]:
    """Кэш последнего успешного CPA-баланса (₽) из state."""
    row = state.get(str(int(store_id)))
    if not isinstance(row, dict):
        return None
    if "last_total" not in row:
        return None
    try:
        return float(row.get("last_total"))
    except (TypeError, ValueError):
        return None


def _remember_store_total(state: dict[str, Any], store_id: int, total: float) -> None:
    key = str(int(store_id))
    row = state.get(key)
    if not isinstance(row, dict):
        row = {"below": False}
        state[key] = row
    row["last_total"] = float(total)
    row["last_check"] = int(time.time())


def _reply_map_key(tg_chat_id: Any, tg_message_id: Any) -> str:
    return f"{normalize_telegram_chat_id(tg_chat_id)}:{int(tg_message_id)}"


def _load_reply_map(db: Database) -> dict[str, Any]:
    raw = (db.get_setting(SETTING_REPLY_MAP) or "").strip()
    if not raw:
        return {}
    try:
        data = json.loads(raw)
        return data if isinstance(data, dict) else {}
    except Exception:
        return {}


def _save_reply_map(db: Database, data: dict[str, Any]) -> None:
    # Оставляем последние N ключей (порядок вставки).
    if len(data) > _MAX_REPLY_MAP:
        keys = list(data.keys())[-_MAX_REPLY_MAP:]
        data = {k: data[k] for k in keys}
    db.set_setting(SETTING_REPLY_MAP, json.dumps(data, ensure_ascii=False))


def remember_tg_reply_target(
    db: Database,
    *,
    tg_chat_id: Any,
    tg_message_id: Any,
    store_id: int,
    avito_chat_id: str,
    item_title: str = "",
) -> None:
    if tg_message_id is None or not avito_chat_id:
        return
    try:
        mid = int(tg_message_id)
    except (TypeError, ValueError):
        return
    data = _load_reply_map(db)
    data[_reply_map_key(tg_chat_id, mid)] = {
        "store_id": int(store_id),
        "avito_chat_id": str(avito_chat_id),
        "item": (item_title or "")[:120],
        "ts": int(time.time()),
    }
    _save_reply_map(db, data)


def lookup_tg_reply_target(
    db: Database,
    *,
    tg_chat_id: Any,
    tg_message_id: Any,
) -> Optional[dict[str, Any]]:
    if tg_message_id is None:
        return None
    try:
        mid = int(tg_message_id)
    except (TypeError, ValueError):
        return None
    data = _load_reply_map(db)
    row = data.get(_reply_map_key(tg_chat_id, mid))
    return row if isinstance(row, dict) else None


async def _send(
    db: Database,
    bot_token: str,
    chat_id: str,
    text: str,
) -> tuple[bool, str, Optional[int]]:
    return await send_telegram_message(
        bot_token,
        chat_id,
        text,
        parse_mode="HTML",
        db=db,
    )


async def _ensure_chat_meta(client: AvitoClient, chat: dict, chat_id: str) -> dict:
    """Если в объекте чата нет товара/users — догружаем getChatById."""
    base = chat if isinstance(chat, dict) else {"id": chat_id}
    has_title = chat_item_title(base) not in ("", "—")
    users = base.get("users")
    has_users = isinstance(users, list) and any(isinstance(u, dict) for u in users)
    has_item_id = bool(chat_avito_item_id(base))
    if has_title and has_users and has_item_id:
        return base
    try:
        full = await client.get_chat(chat_id)
    except Exception:
        log.warning("avito get_chat failed chat=%s", chat_id, exc_info=True)
        return base
    if not isinstance(full, dict) or not full:
        return base
    merged = dict(base)
    merged.update(full)
    if not merged.get("last_message") and base.get("last_message"):
        merged["last_message"] = base.get("last_message")
    return merged


async def _send_chat_alert(
    db: Database,
    bot_token: str,
    chat_id: str,
    store: Store,
    chat: dict,
    msg: dict,
    *,
    our_uid: Optional[int],
) -> tuple[bool, str, Optional[int]]:
    """Текст или фото (одно) в Telegram для входящего Avito-сообщения."""
    tms_info = await _tms_info_for_chat(db, store, chat)
    mtype = str(msg.get("type") or "").strip().lower()
    if mtype == "image":
        img_url = message_image_url(msg)
        if img_url:
            ok_dl, err_dl, raw, ctype = await download_url_bytes(img_url)
            if ok_dl and raw:
                caption = format_chat_photo_caption(
                    store.name or f"#{store.id}",
                    chat,
                    msg,
                    our_user_id=our_uid,
                    tms_info=tms_info,
                )
                fname = "avito.jpg"
                if "png" in (ctype or "").lower():
                    fname = "avito.png"
                ok, err, tg_mid = await send_telegram_photo(
                    bot_token,
                    chat_id,
                    raw,
                    caption=caption,
                    parse_mode="HTML",
                    filename=fname,
                    db=db,
                )
                if ok:
                    return ok, err, tg_mid
                log.warning(
                    "avito image→tg photo fail store=%s: %s — fallback text",
                    store.id,
                    err,
                )
            else:
                log.warning(
                    "avito image download fail store=%s: %s",
                    store.id,
                    err_dl,
                )
    text = format_chat_message(
        store.name or f"#{store.id}",
        chat,
        msg,
        our_user_id=our_uid,
        tms_info=tms_info,
    )
    return await _send(db, bot_token, chat_id, text)


async def _tms_info_for_chat(db: Database, store: Store, chat: dict) -> Optional[dict[str, Any]]:
    aid = chat_avito_item_id(chat)
    if not aid:
        return None
    try:
        client = _client_for_store(store)
        found = await lookup_tms_by_avito_ids(client, [aid], db=db)
        info = found.get(aid)
        return info if isinstance(info, dict) else None
    except Exception:
        log.warning("avito tms lookup chat failed store=%s item=%s", store.id, aid, exc_info=True)
        return None


async def _tms_map_for_order(db: Database, store: Store, order: dict) -> dict[str, Any]:
    ids = [order_item_avito_id(it) for it in order_items_list(order)]
    ids = [x for x in ids if x]
    if not ids:
        return {}
    try:
        client = _client_for_store(store)
        return await lookup_tms_by_avito_ids(client, ids, db=db)
    except Exception:
        log.warning("avito tms lookup order failed store=%s", store.id, exc_info=True)
        return {}


def _avito_store_or_error(db: Database, store_id: int) -> tuple[Optional[Store], str]:
    stores = [s for s in db.list_stores() if int(s.id) == int(store_id)]
    if not stores:
        return None, "магазин Avito не найден"
    store = stores[0]
    if (store.marketplace or "").strip().lower() != "avito":
        return None, "магазин не Avito"
    if not store.active:
        return None, "магазин выключен"
    return store, ""


async def send_avito_reply_from_telegram(
    db: Database,
    *,
    store_id: int,
    avito_chat_id: str,
    text: str,
) -> tuple[bool, str]:
    """Отправка текста в чат Avito от имени магазина."""
    body = (text or "").strip()
    if not body:
        return False, "пустой текст"
    store, err = _avito_store_or_error(db, store_id)
    if not store:
        return False, err
    client = _client_for_store(store)
    try:
        await _ensure_user_id(db, store, client)
        data = await client.send_text_message(
            avito_chat_id,
            body,
            user_id=store.business_id,
        )
        mid = message_id_of(data) if isinstance(data, dict) else ""
        if mid:
            _mark_chat_seen(db, int(store.id), avito_chat_id, mid)
        return True, ""
    except HttpStatusError as e:
        hint = ""
        if e.status == 402:
            hint = " (нужна подписка Avito с API мессенджера)"
        return False, f"Avito HTTP {e.status}{hint}: {str(e.body)[:160]}"
    except Exception as e:
        log.exception("avito reply send failed store=%s chat=%s", store_id, avito_chat_id)
        return False, str(e)[:180]


async def send_avito_image_from_telegram(
    db: Database,
    *,
    store_id: int,
    avito_chat_id: str,
    image_bytes: bytes,
    filename: str = "photo.jpg",
    content_type: str = "image/jpeg",
    caption: str = "",
) -> tuple[bool, str]:
    """Одно фото из Telegram → uploadImages → messages/image (+ опционально caption текстом)."""
    if not image_bytes:
        return False, "пустое фото"
    store, err = _avito_store_or_error(db, store_id)
    if not store:
        return False, err
    client = _client_for_store(store)
    try:
        await _ensure_user_id(db, store, client)
        image_id = await client.upload_image(
            image_bytes,
            filename=filename or "photo.jpg",
            content_type=content_type or "image/jpeg",
            user_id=store.business_id,
        )
        data = await client.send_image_message(
            avito_chat_id,
            image_id,
            user_id=store.business_id,
        )
        mid = message_id_of(data) if isinstance(data, dict) else ""
        if mid:
            _mark_chat_seen(db, int(store.id), avito_chat_id, mid)
        cap = (caption or "").strip()
        if cap:
            ok_t, err_t = await send_avito_reply_from_telegram(
                db,
                store_id=int(store.id),
                avito_chat_id=avito_chat_id,
                text=cap,
            )
            if not ok_t:
                return True, f"фото отправлено, текст нет: {err_t}"
        return True, ""
    except HttpStatusError as e:
        hint = ""
        if e.status == 402:
            hint = " (нужна подписка Avito с API мессенджера)"
        return False, f"Avito HTTP {e.status}{hint}: {str(e.body)[:160]}"
    except Exception as e:
        log.exception("avito image send failed store=%s chat=%s", store_id, avito_chat_id)
        return False, str(e)[:180]


async def poll_store_orders(
    db: Database,
    store: Store,
    *,
    bot_token: str,
    chat_id: str,
    seen: dict[str, Any],
    notify: bool,
) -> dict[str, Any]:
    bucket = _store_bucket(seen, int(store.id))
    known = set(str(x) for x in (bucket.get("orders") or []))
    client = _client_for_store(store)
    date_from = int(time.time()) - ORDERS_LOOKBACK_SEC
    try:
        orders = await client.list_orders_all(
            statuses=list(ORDER_WATCH_STATUSES),
            date_from=date_from,
            max_pages=5,
        )
    except HttpStatusError as e:
        return {
            "store_id": int(store.id),
            "ok": False,
            "error": f"заказы HTTP {e.status}: {str(e.body)[:180]}",
            "new": 0,
        }
    except Exception as e:
        log.exception("avito orders store=%s", store.id)
        return {"store_id": int(store.id), "ok": False, "error": str(e)[:180], "new": 0}

    new_ids: list[str] = []
    sent = 0
    for order in orders:
        oid = order_display_id(order)
        if not oid:
            continue
        if oid in known:
            continue
        new_ids.append(oid)
        known.add(oid)
        if notify and bucket.get("seeded"):
            stock_map = await _tms_map_for_order(db, store, order)
            text = format_order_message(
                store.name or f"#{store.id}",
                order,
                stock_map=stock_map,
            )
            ok, err, _ = await _send(db, bot_token, chat_id, text)
            if ok:
                sent += 1
            else:
                log.warning("avito order tg fail store=%s order=%s: %s", store.id, oid, err)

    # Обновляем seen: старые + новые.
    merged = list(bucket.get("orders") or [])
    for oid in new_ids:
        if oid not in merged:
            merged.append(oid)
    bucket["orders"] = _trim_list(merged, _MAX_SEEN_ORDERS)
    return {
        "store_id": int(store.id),
        "ok": True,
        "error": None,
        "new": sent if (notify and bucket.get("seeded")) else 0,
        "discovered": len(new_ids),
        "total": len(orders),
    }


async def poll_store_messages(
    db: Database,
    store: Store,
    *,
    bot_token: str,
    chat_id: str,
    seen: dict[str, Any],
    notify: bool,
) -> dict[str, Any]:
    bucket = _store_bucket(seen, int(store.id))
    msg_map: dict = bucket.get("messages") if isinstance(bucket.get("messages"), dict) else {}
    client = _client_for_store(store)
    try:
        await _ensure_user_id(db, store, client)
        recent = await client.list_chats(unread_only=False, limit=50)
        unread = await client.list_chats(unread_only=True, limit=50)
    except HttpStatusError as e:
        hint = ""
        if e.status == 402:
            hint = " (нужна подписка Avito с API мессенджера)"
        return {
            "store_id": int(store.id),
            "ok": False,
            "error": f"чаты HTTP {e.status}{hint}: {str(e.body)[:160]}",
            "new": 0,
        }
    except Exception as e:
        log.exception("avito chats store=%s", store.id)
        return {"store_id": int(store.id), "ok": False, "error": str(e)[:180], "new": 0}

    by_id: dict[str, dict] = {}
    for row in (recent or []) + (unread or []):
        cid = chat_id_of(row)
        if cid:
            by_id[cid] = row
    active_replies = _active_reply_chats(db, int(store.id))
    for cid in active_replies:
        by_id.setdefault(cid, {"id": cid})

    our_uid = store.business_id
    sent = 0
    discovered = 0

    for cid, chat in by_id.items():
        prev = str(msg_map.get(cid) or "")
        known = cid in msg_map or cid in active_replies
        msgs: list[dict] = []
        if known:
            try:
                msgs = _newest_first(await client.list_chat_messages(cid, limit=_MSG_FETCH_LIMIT))
            except Exception:
                log.warning("avito messages fetch failed store=%s chat=%s", store.id, cid, exc_info=True)
                msgs = []
        if not msgs:
            lm = chat_last_message(chat)
            if lm:
                msgs = [lm]

        if not msgs:
            continue

        newest_id = _stable_message_id(cid, msgs[0])
        new_incoming: list[dict] = []
        cursor_hit = False
        for m in msgs:
            mid = _stable_message_id(cid, m)
            if prev and mid == prev:
                cursor_hit = True
                break
            if _is_incoming_buyer_message(m, our_uid):
                new_incoming.append(m)

        # Новые входящие собраны newest-first → шлём от старых к новым.
        new_incoming = list(reversed(new_incoming))
        now_ts = int(time.time())
        if prev and not cursor_hit:
            # Курсор уехал за окно fetch (простой/деплой/много новых) —
            # раньше сюда выгружалась вся пачка ≤10 и это выглядело как спам старых.
            recent = [m for m in new_incoming if _msg_is_recent(m, now_ts=now_ts)]
            log.warning(
                "avito msg cursor gap store=%s chat=%s prev=%s window=%s recent=%s",
                store.id,
                cid,
                prev[:16],
                len(new_incoming),
                len(recent),
            )
            new_incoming = recent[-_MAX_NEW_MSGS_PER_CHAT:]
        elif not known:
            # Первый раз видим чат: не выгружаем историю, только последнее входящее
            # и только если оно свежее — иначе просто засеваем курсор.
            new_incoming = new_incoming[-1:]
            if new_incoming and not _msg_is_recent(new_incoming[-1], now_ts=now_ts):
                new_incoming = []

        if not new_incoming:
            if newest_id:
                # touch: активный чат не должен вытесняться trim'ом как «старый».
                msg_map.pop(cid, None)
                msg_map[cid] = newest_id
            continue

        discovered += len(new_incoming)
        to_send = new_incoming[-_MAX_NEW_MSGS_PER_CHAT:]
        if notify and bucket.get("seeded"):
            chat_meta = await _ensure_chat_meta(client, chat, cid)
            by_id[cid] = chat_meta
            for m in to_send:
                ok, err, tg_mid = await _send_chat_alert(
                    db,
                    bot_token,
                    chat_id,
                    store,
                    chat_meta,
                    m,
                    our_uid=our_uid,
                )
                if ok:
                    sent += 1
                    remember_tg_reply_target(
                        db,
                        tg_chat_id=chat_id,
                        tg_message_id=tg_mid,
                        store_id=int(store.id),
                        avito_chat_id=cid,
                        item_title=chat_item_title(chat_meta),
                    )
                else:
                    log.warning("avito msg tg fail store=%s chat=%s: %s", store.id, cid, err)
                await asyncio.sleep(0.25)
        if newest_id:
            msg_map.pop(cid, None)
            msg_map[cid] = newest_id

    bucket["messages"] = _trim_dict(msg_map, _MAX_SEEN_MESSAGES)
    return {
        "store_id": int(store.id),
        "ok": True,
        "error": None,
        "new": sent if (notify and bucket.get("seeded")) else 0,
        "discovered": discovered,
        "chats": len(by_id),
    }


async def poll_store_balance(
    db: Database,
    store: Store,
    *,
    bot_token: str,
    chat_id: str,
    state: dict[str, Any],
    threshold: float,
    notify: bool,
) -> dict[str, Any]:
    """CPA-кошелёк Avito (копейки→₽): одно уведомление при пересечении порога вниз."""
    key = str(int(store.id))
    row = state.get(key)
    if not isinstance(row, dict):
        row = {"below": False}
        state[key] = row

    client = _client_for_store(store)
    try:
        await _ensure_user_id(db, store, client)
        # Ads API на этом токене даёт 400 Invalid x-projectid; деньги в CPA.
        cpa_raw = await client.get_cpa_balance()
    except HttpStatusError as e:
        return {
            "store_id": int(store.id),
            "ok": False,
            "error": f"cpa balance HTTP {e.status}: {str(e.body)[:160]}",
            "alerted": False,
        }
    except Exception as e:
        log.exception("avito cpa balance store=%s", store.id)
        return {"store_id": int(store.id), "ok": False, "error": str(e)[:180], "alerted": False}

    total, _kopeks = parse_cpa_balance(cpa_raw)
    was_below = bool(row.get("below"))
    is_below = total < float(threshold)
    alerted = False

    if is_below and not was_below and notify:
        text = format_balance_low_message(store.name or f"#{store.id}", total=total)
        ok, err, _ = await _send(db, bot_token, chat_id, text)
        if ok:
            alerted = True
        else:
            log.warning("avito balance tg fail store=%s: %s", store.id, err)
            row["last_total"] = total
            row["last_check"] = int(time.time())
            return {
                "store_id": int(store.id),
                "ok": True,
                "error": None,
                "total": total,
                "below": is_below,
                "alerted": False,
                "tg_error": err,
            }

    row["below"] = is_below
    row["last_total"] = total
    row["last_check"] = int(time.time())
    return {
        "store_id": int(store.id),
        "ok": True,
        "error": None,
        "total": total,
        "below": is_below,
        "alerted": alerted,
    }


async def run_avito_notify_cycle(
    db: Database,
    *,
    bot_token: str,
    chat_id: str,
    force_notify: bool = False,
) -> dict[str, Any]:
    """
    Один цикл опроса. force_notify=True — слать даже на первом прогоне
    (кнопка «сейчас» после seed всё равно шлёт только реально новые).
    """
    stores = _avito_stores(db)
    seen = _load_seen(db)
    bal_state = _load_balance_state(db)
    do_orders = orders_notify_enabled(db)
    do_messages = messages_notify_enabled(db)
    do_balance = balance_notify_enabled(db)
    threshold = balance_threshold_rub(db)
    daily_hh, daily_mm = balance_daily_time_msk(db)

    results_orders: list[dict] = []
    results_messages: list[dict] = []
    results_balance: list[dict] = []
    orders_sent = 0
    messages_sent = 0
    balance_alerts = 0
    balance_daily_sent = False
    balance_checked = 0
    balance_skipped = 0
    daily_rows: list[tuple[str, float]] = []
    # Ежедневный дайджест — после HH:MM МСК из настроек, 1 раз/сутки.
    want_daily = bool(
        do_balance and _daily_digest_due(bal_state, hour=daily_hh, minute=daily_mm)
    )
    now_ts = time.time()

    for store in stores:
        bucket = _store_bucket(seen, int(store.id))
        seeded = bool(bucket.get("seeded"))
        notify = bool(seeded or force_notify)
        if do_orders:
            r = await poll_store_orders(
                db,
                store,
                bot_token=bot_token,
                chat_id=chat_id,
                seen=seen,
                notify=notify,
            )
            results_orders.append(r)
            orders_sent += int(r.get("new") or 0)
        if do_messages:
            r = await poll_store_messages(
                db,
                store,
                bot_token=bot_token,
                chat_id=chat_id,
                seen=seen,
                notify=notify,
            )
            results_messages.append(r)
            messages_sent += int(r.get("new") or 0)
        if do_balance:
            # CPA: опрос ≤1 раз/час (или сразу, если daily без кэша / ручной force).
            # want_daily сам по себе НЕ форсит CPA каждый цикл — иначе при TOPIC_CLOSED
            # получаем 429 и ломаем кнопку теста (лимит CPA ~1/мин).
            cached_total = _store_last_total(bal_state, int(store.id))
            due = bool(
                force_notify
                or _balance_poll_due(bal_state, int(store.id), now_ts=now_ts)
                or (want_daily and cached_total is None)
            )
            if not due:
                balance_skipped += 1
                results_balance.append(
                    {
                        "store_id": int(store.id),
                        "ok": True,
                        "skipped": True,
                        "reason": "balance_poll_not_due",
                        "total": cached_total,
                        "alerted": False,
                    }
                )
                if want_daily and cached_total is not None:
                    daily_rows.append((store.name or f"#{store.id}", float(cached_total)))
            else:
                r = await poll_store_balance(
                    db,
                    store,
                    bot_token=bot_token,
                    chat_id=chat_id,
                    state=bal_state,
                    threshold=threshold,
                    notify=True,
                )
                results_balance.append(r)
                balance_checked += 1
                if r.get("alerted"):
                    balance_alerts += 1
                if want_daily and r.get("ok") and r.get("total") is not None:
                    daily_rows.append((store.name or f"#{store.id}", float(r["total"])))
                elif want_daily and cached_total is not None:
                    # CPA упал (часто 429) — всё равно собрать daily из кэша.
                    daily_rows.append((store.name or f"#{store.id}", float(cached_total)))
        bucket["seeded"] = True

    if want_daily and daily_rows:
        text = format_balance_daily_message(daily_rows)
        ok, err, _ = await _send(db, bot_token, chat_id, text)
        if ok:
            balance_daily_sent = True
            _mark_daily_sent(bal_state)
        else:
            log.warning("avito balance daily digest tg fail: %s", err)

    _save_seen(db, seen)
    if do_balance:
        _save_balance_state(db, bal_state)
    db.set_setting(SETTING_LAST_CHECK, str(int(time.time())))

    return {
        "ok": True,
        "stores": len(stores),
        "orders_sent": orders_sent,
        "messages_sent": messages_sent,
        "balance_alerts": balance_alerts,
        "balance_daily_sent": balance_daily_sent,
        "balance_checked": balance_checked,
        "balance_skipped": balance_skipped,
        "balance_threshold": threshold,
        "balance_poll_seconds": BALANCE_POLL_SECONDS,
        "balance_daily_time": f"{daily_hh:02d}:{daily_mm:02d}",
        "orders": results_orders,
        "messages": results_messages,
        "balance": results_balance,
        "orders_enabled": do_orders,
        "messages_enabled": do_messages,
        "balance_enabled": do_balance,
    }


async def send_avito_balance_test(
    db: Database,
    *,
    bot_token: str,
    chat_id: str,
) -> dict[str, Any]:
    """Сразу прочитать CPA и отправить тестовое сообщение в TG.

    При 429/ошибке CPA — берём last_total из кэша (если есть), чтобы тест
    не ломался из‑за лимита Avito ~1 запрос/мин.
    """
    stores = _avito_stores(db)
    if not stores:
        return {"ok": False, "error": "нет активных магазинов Avito", "sent": False}
    bal_state = _load_balance_state(db)
    rows: list[tuple[str, float]] = []
    details: list[dict[str, Any]] = []
    state_dirty = False

    async def _fetch_cpa(client: AvitoClient) -> dict:
        try:
            return await client.get_cpa_balance()
        except HttpStatusError as e:
            # Лимит CPA ~1/мин — одна короткая повторная попытка.
            if int(e.status) == 429:
                await asyncio.sleep(2.5)
                return await client.get_cpa_balance()
            raise

    for store in stores:
        name = store.name or f"#{store.id}"
        client = _client_for_store(store)
        cached = _store_last_total(bal_state, int(store.id))
        try:
            await _ensure_user_id(db, store, client)
            cpa_raw = await _fetch_cpa(client)
            total, kopeks = parse_cpa_balance(cpa_raw)
            rows.append((name, float(total)))
            _remember_store_total(bal_state, int(store.id), float(total))
            state_dirty = True
            details.append(
                {
                    "store_id": int(store.id),
                    "name": store.name,
                    "ok": True,
                    "source": "live",
                    "total": float(total),
                    "kopeks": float(kopeks),
                    "text": format_rub_kopecks_ru(total),
                }
            )
        except HttpStatusError as e:
            err = f"HTTP {e.status}: {str(e.body)[:160]}"
            if cached is not None:
                rows.append((name, float(cached)))
                details.append(
                    {
                        "store_id": int(store.id),
                        "name": store.name,
                        "ok": True,
                        "source": "cache",
                        "total": float(cached),
                        "text": format_rub_kopecks_ru(cached),
                        "warning": err,
                    }
                )
            else:
                details.append(
                    {
                        "store_id": int(store.id),
                        "name": store.name,
                        "ok": False,
                        "error": err,
                    }
                )
        except Exception as e:
            log.exception("avito balance test store=%s", store.id)
            err = str(e)[:180]
            if cached is not None:
                rows.append((name, float(cached)))
                details.append(
                    {
                        "store_id": int(store.id),
                        "name": store.name,
                        "ok": True,
                        "source": "cache",
                        "total": float(cached),
                        "text": format_rub_kopecks_ru(cached),
                        "warning": err,
                    }
                )
            else:
                details.append(
                    {
                        "store_id": int(store.id),
                        "name": store.name,
                        "ok": False,
                        "error": err,
                    }
                )

    if state_dirty:
        _save_balance_state(db, bal_state)

    if not rows:
        parts = [
            f"{d.get('name') or d.get('store_id')}: {d.get('error')}"
            for d in details
            if d.get("error")
        ]
        joined = "; ".join(parts) if parts else "нет данных"
        return {
            "ok": False,
            "error": f"не удалось получить баланс ни по одному магазину — {joined}",
            "sent": False,
            "stores": details,
        }
    text = format_balance_test_message(rows)
    ok, err, mid = await _send(db, bot_token, chat_id, escape_tg_html(text))
    if not ok:
        hint = err or "telegram send failed"
        if "TOPIC_CLOSED" in str(hint):
            hint = (
                f"{hint}. Чат/топик закрыт — откройте топик или смените "
                "«Чат для Avito» в настройках"
            )
        return {
            "ok": False,
            "error": hint,
            "sent": False,
            "stores": details,
            "text": text,
        }
    return {
        "ok": True,
        "sent": True,
        "tg_message_id": mid,
        "text": text,
        "stores": details,
        "cached_used": any(d.get("source") == "cache" for d in details),
    }
