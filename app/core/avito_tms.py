"""
Avito объявление → артикул TMS → остаток на складе.

Цепочка:
  avito_id → GET /autoload/v2/items/ad_ids → ad_id
  ad_id 728378 или 728378-1 → sku 728378
  sku → GET TMS /api/v1/warehouse/product?sku=…

Любая ошибка глотается: уведомление Avito должно уйти и без этих строк.
"""
from __future__ import annotations

import logging
import os
import re
import time
from typing import Any, Optional

from app.alice.config import resolve_tms_base_url
from app.alice.tms_client import TmsClient, TmsError
from app.db import Database

from .avito_client import AvitoClient

log = logging.getLogger("avito_tms")

# 728378-1 → 728378; чистый артикул 728378 оставляем как есть.
_AD_ID_SKU_RE = re.compile(r"^(\d+)(?:-\d+)?$")

_AD_ID_TTL_SEC = 6 * 3600
_STOCK_TTL_SEC = 60

# avito_id → (expires_at, ad_id or "")
_ad_id_cache: dict[str, tuple[float, str]] = {}
# sku → (expires_at, stock or None, known)
_stock_cache: dict[int, tuple[float, Optional[int], bool]] = {}


def tms_sku_from_ad_id(ad_id: Any) -> Optional[int]:
    """Артикул TMS из ad_id фида. None, если формат не наш."""
    s = str(ad_id or "").strip()
    if not s:
        return None
    m = _AD_ID_SKU_RE.match(s)
    if not m:
        return None
    try:
        sku = int(m.group(1))
    except (TypeError, ValueError):
        return None
    return sku if sku > 0 else None


def tms_stock_lines(info: Optional[dict[str, Any]]) -> list[str]:
    """Строки для Telegram: артикул и остаток. Пусто, если данных нет."""
    if not isinstance(info, dict):
        return []
    sku = info.get("sku")
    if sku is None or str(sku).strip() == "":
        return []
    lines = [f"Артикул TMS: {sku}"]
    if info.get("stock_known"):
        stock = info.get("stock")
        if stock is None:
            lines.append("Остаток TMS: нет данных")
        else:
            lines.append(f"Остаток TMS: {stock}")
    return lines


SETTING_TMS_TOKEN = "tms_api_token"


def _tms_token(db: Optional[Database] = None) -> str:
    if db is not None:
        stored = (db.get_setting(SETTING_TMS_TOKEN) or "").strip()
        if stored:
            return stored
    return (os.getenv("TMS_API_TOKEN") or "").strip()


def _tms_base_url() -> str:
    return resolve_tms_base_url()


def _cache_get_ad_id(avito_id: str) -> Optional[str]:
    row = _ad_id_cache.get(avito_id)
    if not row:
        return None
    exp, ad_id = row
    if exp < time.time():
        _ad_id_cache.pop(avito_id, None)
        return None
    return ad_id


def _cache_put_ad_id(avito_id: str, ad_id: str) -> None:
    _ad_id_cache[avito_id] = (time.time() + _AD_ID_TTL_SEC, ad_id)


def _cache_get_stock(sku: int) -> Optional[tuple[Optional[int], bool]]:
    row = _stock_cache.get(int(sku))
    if not row:
        return None
    exp, stock, known = row
    if exp < time.time():
        _stock_cache.pop(int(sku), None)
        return None
    return stock, known


def _cache_put_stock(sku: int, stock: Optional[int], known: bool) -> None:
    _stock_cache[int(sku)] = (time.time() + _STOCK_TTL_SEC, stock, known)


def _parse_stock(raw: Any) -> tuple[Optional[int], bool]:
    """Вернуть (stock, known). known=False — поля нет / битое."""
    if raw is None:
        return None, True  # TMS: null = нет данных, это валидный ответ
    try:
        return int(raw), True
    except (TypeError, ValueError):
        return None, False


async def lookup_tms_by_avito_ids(
    client: AvitoClient,
    avito_ids: list[str],
    *,
    db: Optional[Database] = None,
) -> dict[str, dict[str, Any]]:
    """
    Для каждого avito_id вернуть {sku, stock, stock_known} если удалось.
    Нет ключа = эту позицию показывать без артикула/остатка.
    """
    ids: list[str] = []
    seen: set[str] = set()
    for raw in avito_ids or []:
        aid = str(raw or "").strip()
        if not aid or aid in seen:
            continue
        seen.add(aid)
        ids.append(aid)
    if not ids:
        return {}

    ad_by_avito: dict[str, str] = {}
    missing: list[str] = []
    for aid in ids:
        cached = _cache_get_ad_id(aid)
        if cached is None:
            missing.append(aid)
        elif cached:
            ad_by_avito[aid] = cached

    if missing:
        fetch_ok = True
        try:
            fetched = await client.get_autoload_ad_ids(missing)
        except Exception:
            log.warning("avito autoload ad_ids failed ids=%s", ",".join(missing)[:120], exc_info=True)
            fetched = {}
            fetch_ok = False
        for aid in missing:
            ad_id = ""
            if isinstance(fetched, dict):
                raw_ad = fetched.get(aid)
                if raw_ad:
                    ad_id = str(raw_ad).strip()
            if fetch_ok:
                _cache_put_ad_id(aid, ad_id)
            if ad_id:
                ad_by_avito[aid] = ad_id

    sku_by_avito: dict[str, int] = {}
    for aid, ad_id in ad_by_avito.items():
        sku = tms_sku_from_ad_id(ad_id)
        if sku:
            sku_by_avito[aid] = sku

    if not sku_by_avito:
        return {}

    stock_by_sku: dict[int, tuple[Optional[int], bool]] = {}
    need_tms = [sku for sku in set(sku_by_avito.values()) if _cache_get_stock(sku) is None]
    for sku in set(sku_by_avito.values()):
        cached_stock = _cache_get_stock(sku)
        if cached_stock is not None:
            stock_by_sku[sku] = cached_stock

    token = _tms_token(db)
    if need_tms and token:
        tms = TmsClient(
            base_url=_tms_base_url(),
            token=token,
            operator="Avito-Notify",
            timeout_s=15.0,
        )
        try:
            for sku in need_tms:
                try:
                    product = await tms.get_product_by_sku(int(sku))
                    stock, known = _parse_stock(product.get("stock") if isinstance(product, dict) else None)
                    _cache_put_stock(sku, stock, known)
                    stock_by_sku[sku] = (stock, known)
                except TmsError as e:
                    log.warning("tms stock sku=%s code=%s: %s", sku, e.code, e.message)
                    # Не кэшируем ошибку надолго — в следующий раз можно повторить.
                except Exception:
                    log.warning("tms stock sku=%s failed", sku, exc_info=True)
        finally:
            await tms.aclose()
    elif need_tms and not token:
        log.warning("TMS ключ не задан — в Avito-уведомлении будет артикул, но без остатка")

    out: dict[str, dict[str, Any]] = {}
    for aid, sku in sku_by_avito.items():
        info: dict[str, Any] = {"sku": sku, "stock": None, "stock_known": False}
        if sku in stock_by_sku:
            stock, known = stock_by_sku[sku]
            info["stock"] = stock
            info["stock_known"] = bool(known)
        out[aid] = info
    return out
