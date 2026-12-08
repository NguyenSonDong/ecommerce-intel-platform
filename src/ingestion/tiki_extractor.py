"""Sequential Tiki bronze extractor for products and buyer-PII-free reviews."""

from __future__ import annotations

import argparse
import csv
import logging
import random
import re
import time
from collections import Counter
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta, timezone
from email.utils import parsedate_to_datetime
from pathlib import Path
from typing import Any

import httpx
import pyarrow as pa
import pyarrow.parquet as pq
from pydantic import ValidationError

from src.ingestion.schemas import ProductCategory, TikiProduct, TikiReview

logger = logging.getLogger(__name__)

VN_TZ = timezone(timedelta(hours=7))

TIKI_LISTINGS_URL = "https://tiki.vn/api/personalish/v1/blocks/listings"
TIKI_PRODUCT_URL = "https://tiki.vn/api/v2/products/{product_id}"
TIKI_REVIEWS_URL = "https://tiki.vn/api/v2/reviews"
TIKI_SELLER_WIDGET_URL = "https://api.tiki.vn/shopping/v2/widgets/seller"

DEFAULT_OUTPUT_DIR = Path("data/bronze/tiki")
DEFAULT_MAPPING_PATH = Path("data/mapping/dim_product_mapping.csv")
DEFAULT_TARGET_PER_CATEGORY = 220
LISTING_PAGE_SIZE = 40
REVIEW_PAGE_SIZE = 20
MAX_LISTING_PAGES = 20
MAX_REVIEW_PAGES = 3
MAX_REVIEWS_PER_PRODUCT = 50
REVIEW_FLUSH_INTERVAL = 50
DEFAULT_MAX_RETRIES = 3
DEFAULT_MAX_CONSECUTIVE_BLOCKS = 3

EXCLUDED_NAME_TERMS: tuple[str, ...] = ("giả cơ", "soundbar")

CATEGORY_PRICE_RANGES: dict[ProductCategory, tuple[int, int]] = {
    ProductCategory.WIRELESS_EARBUDS: (200_000, 5_000_000),
    ProductCategory.POWER_BANK: (200_000, 3_000_000),
    ProductCategory.WIRELESS_MOUSE: (200_000, 4_000_000),
    ProductCategory.MECHANICAL_KEYBOARD: (350_000, 5_000_000),
    ProductCategory.MINI_BLUETOOTH_SPEAKER: (300_000, 5_000_000),
}

_ISO_DATE_RE = re.compile(r"\d{4}-\d{2}-\d{2}")

CATEGORY_CONFIG: dict[ProductCategory, tuple[int, str]] = {
    ProductCategory.WIRELESS_EARBUDS: (1811, "tai-nghe-bluetooth"),
    ProductCategory.POWER_BANK: (1821, "pin-sac-du-phong"),
    ProductCategory.WIRELESS_MOUSE: (1838, "chuot-van-phong-khong-day"),
    ProductCategory.MECHANICAL_KEYBOARD: (5267, "ban-phim-choi-game"),
    ProductCategory.MINI_BLUETOOTH_SPEAKER: (2324, "loa-bluetooth"),
}

DEFAULT_LISTING_SORT = "top_seller"
MAX_TARGETED_PAGES_PER_BRAND = 2
KEYBOARD_SCOPE_TERMS: tuple[str, ...] = ("cơ", "mechanical", "không dây", "wireless", "bluetooth")
# Extra listing categories that supplement CATEGORY_CONFIG (Tiki 5267 only has ~150 items).
EXTRA_CATEGORY_SOURCES: dict[ProductCategory, tuple[tuple[int, str], ...]] = {
    ProductCategory.MECHANICAL_KEYBOARD: ((1830, "ban-phim"),),
}
# Brands verified on both CellphoneS (2026-12-07) and Tiki listings (2026-12-08 probe).
OVERLAP_BRAND_QUERIES: dict[ProductCategory, tuple[str, ...]] = {
    ProductCategory.POWER_BANK: (
        "baseus",
        "ugreen",
        "cuktech",
        "anker",
        "aukey",
        "energizer",
        "mophie",
        "innostyle",
        "xiaomi",
        "pisen",
    ),
    ProductCategory.WIRELESS_EARBUDS: (
        "baseus",
        "edifier",
        "jbl",
        "anker",
        "sony",
        "xiaomi",
        "havit",
        "apple",
        "qcy",
        "sennheiser",
        "marshall",
    ),
    ProductCategory.WIRELESS_MOUSE: (
        "logitech",
        "rapoo",
        "ugreen",
        "e-dra",
        "dareu",
        "asus",
        "hp",
        "dell",
        "havit",
        "targus",
    ),
    ProductCategory.MECHANICAL_KEYBOARD: (
        "logitech",
        "e-dra",
        "dareu",
        "rapoo",
        "asus",
        "philips",
    ),
    ProductCategory.MINI_BLUETOOTH_SPEAKER: (
        "edifier",
        "marshall",
        "jbl",
        "sony",
        "anker",
        "divoom",
        "xiaomi",
        "energizer",
        "havit",
    ),
}

DEFAULT_HEADERS: dict[str, str] = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
    ),
    "Accept": "application/json, text/plain, */*",
    "Accept-Language": "vi-VN,vi;q=0.9,en-US;q=0.8,en;q=0.7",
    "Referer": "https://tiki.vn/",
}

TIKI_PRODUCT_ARROW_SCHEMA = pa.schema(
    [
        ("product_id", pa.int64()),
        ("spid", pa.int64()),
        ("name", pa.string()),
        ("brand_name", pa.string()),
        ("category", pa.string()),
        ("price", pa.int64()),
        ("original_price", pa.int64()),
        ("discount_rate", pa.float64()),
        ("quantity_sold", pa.int64()),
        ("rating_average", pa.float64()),
        ("review_count", pa.int64()),
        ("seller_id", pa.int64()),
        ("seller_name", pa.string()),
        ("is_official_store", pa.bool_()),
        ("crawl_date", pa.date32()),
    ]
)

TIKI_REVIEW_ARROW_SCHEMA = pa.schema(
    [
        ("review_id", pa.int64()),
        ("product_id", pa.int64()),
        ("spid", pa.int64()),
        ("seller_id", pa.int64()),
        ("review_rating", pa.int32()),
        ("review_content", pa.string()),
        ("review_created_at", pa.timestamp("us", tz="UTC")),
        ("crawl_date", pa.date32()),
    ]
)


class TikiExtractionError(RuntimeError):
    """Raised when Tiki extraction yields no valid products or cannot proceed."""


class TikiBlockedError(TikiExtractionError):
    """Raised when repeated blocking/transient errors force an early abort."""


@dataclass(frozen=True)
class ExtractionResult:
    """Outputs produced by a Tiki extraction run."""

    crawl_date: date
    products: list[TikiProduct]
    reviews: list[TikiReview]
    products_path: Path
    reviews_path: Path | None


def default_crawl_date(now: datetime | None = None) -> date:
    """Return today's date in Vietnam timezone (UTC+7)."""
    if now is None:
        return datetime.now(VN_TZ).date()
    aware = now.replace(tzinfo=UTC) if now.tzinfo is None else now
    return aware.astimezone(VN_TZ).date()


def parse_crawl_date(raw: str | None, now: datetime | None = None) -> date:
    """Parse strict YYYY-MM-DD crawl date or default to today in UTC+7."""
    if raw is None:
        return default_crawl_date(now)
    stripped = raw.strip()
    if not _ISO_DATE_RE.fullmatch(stripped):
        raise ValueError(f"Invalid --crawl-date {raw!r}: expected YYYY-MM-DD.")
    return date.fromisoformat(stripped)


def parse_categories(raw_categories: Sequence[str] | None) -> list[ProductCategory]:
    """Parse CLI category arguments into deduplicated ProductCategory values."""
    if not raw_categories:
        return list(ProductCategory)
    resolved: list[ProductCategory] = []
    seen: set[ProductCategory] = set()
    for token in raw_categories:
        for part in token.split(","):
            cleaned = part.strip().lower()
            if not cleaned:
                continue
            try:
                category = ProductCategory(cleaned)
            except ValueError as exc:
                valid = ", ".join(c.value for c in ProductCategory)
                raise ValueError(f"Unknown category {part!r}; expected one of: {valid}") from exc
            if category not in seen:
                seen.add(category)
                resolved.append(category)
    if not resolved:
        raise ValueError("At least one valid category must be specified.")
    return resolved


def _is_positive_int(value: Any) -> bool:
    return isinstance(value, int) and not isinstance(value, bool) and value > 0


def _parse_positive_int(value: Any) -> int | None:
    if _is_positive_int(value):
        return value
    if isinstance(value, str):
        stripped = value.strip()
        if stripped.isdigit():
            parsed = int(stripped)
            return parsed if parsed > 0 else None
    return None


def _in_price_range(price: Any, category: ProductCategory) -> bool:
    if isinstance(price, bool) or not isinstance(price, int | float):
        return False
    low, high = CATEGORY_PRICE_RANGES[category]
    return low <= price <= high


def _is_excluded_name(name: Any) -> bool:
    return isinstance(name, str) and any(term in name.lower() for term in EXCLUDED_NAME_TERMS)


def _load_mapped_tiki_ids(mapping_path: Path | None) -> set[int]:
    if mapping_path is None or not mapping_path.exists():
        return set()
    mapped_ids: set[int] = set()
    with mapping_path.open("r", encoding="utf-8-sig", newline="") as handle:
        for row in csv.DictReader(handle):
            if (row.get("source") or "").strip().lower() != "tiki":
                continue
            pid = _parse_positive_int(row.get("platform_product_id"))
            if pid is not None:
                mapped_ids.add(pid)
    return mapped_ids


def _read_existing_products(products_path: Path) -> list[TikiProduct]:
    rows = pq.ParquetFile(products_path).read().to_pylist()
    return [TikiProduct.model_validate(row) for row in rows]


def _read_existing_reviews(reviews_path: Path) -> list[TikiReview]:
    rows = pq.ParquetFile(reviews_path).read().to_pylist()
    return [TikiReview.model_validate(row) for row in rows]


def _parse_retry_after(header_value: str | None, now: datetime | None = None) -> float | None:
    if not header_value:
        return None
    stripped = header_value.strip()
    try:
        seconds = float(stripped)
    except ValueError:
        try:
            retry_dt = parsedate_to_datetime(stripped)
        except (TypeError, ValueError, OverflowError):
            return None
        aware_retry = retry_dt.replace(tzinfo=UTC) if retry_dt.tzinfo is None else retry_dt
        ref_now = datetime.now(UTC) if now is None else now
        return max(0.0, (aware_retry - ref_now).total_seconds())
    return seconds if seconds >= 0 else None


def _compute_backoff(
    attempt: int,
    retry_after: str | None = None,
    *,
    base_delay: float = 2.0,
    max_delay: float = 120.0,
) -> float:
    exp_delay = min(30.0, base_delay * (2**attempt))
    ra_seconds = _parse_retry_after(retry_after)
    delay = max(exp_delay, ra_seconds) if ra_seconds is not None else exp_delay
    return min(max_delay, max(0.0, delay))


class TikiExtractor:
    """Single-threaded sequential crawler for Tiki listings, product details, and reviews."""

    def __init__(
        self,
        *,
        client: httpx.Client | None = None,
        transport: httpx.BaseTransport | None = None,
        sleep_fn: Callable[[float], None] = time.sleep,
        target_per_category: int = DEFAULT_TARGET_PER_CATEGORY,
        max_retries: int = DEFAULT_MAX_RETRIES,
        max_consecutive_blocks: int = DEFAULT_MAX_CONSECUTIVE_BLOCKS,
        max_review_pages: int = MAX_REVIEW_PAGES,
        max_reviews_per_product: int = MAX_REVIEWS_PER_PRODUCT,
        timeout: float = 15.0,
        hybrid_discovery: bool = False,
    ) -> None:
        if target_per_category < 1:
            raise ValueError("target_per_category must be >= 1.")
        self._owns_client = client is None
        self._client = client or httpx.Client(
            headers=DEFAULT_HEADERS,
            timeout=timeout,
            transport=transport,
            follow_redirects=True,
        )
        self._sleep_fn = sleep_fn
        self._target_per_category = target_per_category
        self._max_retries = max_retries
        self._max_consecutive_blocks = max_consecutive_blocks
        self._max_review_pages = max_review_pages
        self._max_reviews_per_product = max_reviews_per_product
        self._hybrid_discovery = hybrid_discovery
        self._has_requested = False
        self._consecutive_blocks = 0
        self._seller_official_cache: dict[int, bool | None] = {}

    def close(self) -> None:
        if self._owns_client:
            self._client.close()

    def __enter__(self) -> TikiExtractor:
        return self

    def __exit__(self, *_args: object) -> None:
        self.close()

    def _record_block(self, reason: str) -> None:
        self._consecutive_blocks += 1
        logger.warning(
            "%s (consecutive_blocks=%d/%d)",
            reason,
            self._consecutive_blocks,
            self._max_consecutive_blocks,
        )
        if self._consecutive_blocks >= self._max_consecutive_blocks:
            raise TikiBlockedError(
                f"Stopped early after {self._consecutive_blocks} consecutive failures: {reason}"
            )

    def _get_json(
        self,
        url: str,
        *,
        params: dict[str, Any] | None = None,
        max_retries: int | None = None,
        count_blocks: bool = True,
    ) -> dict[str, Any] | None:
        retries = self._max_retries if max_retries is None else max_retries
        if self._has_requested:
            self._sleep_fn(random.uniform(1.5, 2.5))
        self._has_requested = True

        for attempt in range(retries + 1):
            try:
                response = self._client.get(url, params=params)
            except httpx.RequestError as exc:
                if attempt < retries:
                    delay = _compute_backoff(attempt)
                    logger.warning("Request error on %s (%s); retry in %.1fs", url, exc, delay)
                    self._sleep_fn(delay)
                    continue
                if count_blocks:
                    self._record_block(f"request error on {url}: {exc}")
                else:
                    logger.warning("Optional request error on %s: %s", url, exc)
                return None

            status = response.status_code
            if status == 200:
                try:
                    payload = response.json()
                except ValueError:
                    if count_blocks:
                        self._record_block(f"invalid JSON payload from {url}")
                    else:
                        logger.warning("Invalid JSON payload from %s", url)
                    return None
                if not isinstance(payload, dict):
                    if count_blocks:
                        self._record_block(
                            f"unexpected JSON type {type(payload).__name__} from {url}"
                        )
                    else:
                        logger.warning("Unexpected JSON type from %s", url)
                    return None
                if count_blocks:
                    self._consecutive_blocks = 0
                return payload

            if status == 429 or 500 <= status < 600:
                if attempt < retries:
                    delay = _compute_backoff(attempt, response.headers.get("Retry-After"))
                    logger.warning("HTTP %d on %s; retry in %.1fs", status, url, delay)
                    self._sleep_fn(delay)
                    continue
                if count_blocks:
                    self._record_block(f"HTTP {status} after retries on {url}")
                else:
                    logger.warning("Optional request HTTP %d after retries on %s", status, url)
                return None

            if status in (401, 403):
                if count_blocks:
                    self._record_block(f"HTTP {status} blocked on {url}")
                else:
                    logger.warning("Optional request HTTP %d on %s", status, url)
                return None

            logger.warning("HTTP %d on %s; skipping", status, url)
            return None

        return None

    def _is_official_store(
        self,
        detail: dict[str, Any],
        current_seller: dict[str, Any],
        seller_id: int,
    ) -> bool | None:
        for flag in (
            current_seller.get("is_official"),
            current_seller.get("is_official_store"),
            detail.get("is_official_store"),
        ):
            if isinstance(flag, bool):
                return flag

        if seller_id in self._seller_official_cache:
            return self._seller_official_cache[seller_id]

        # /api/v2/products/{id} does not expose official-store status for non-Tiki-Trading brands;
        # query seller widget once per unique seller_id and preserve None when unavailable.
        payload = self._get_json(
            TIKI_SELLER_WIDGET_URL,
            params={"seller_id": seller_id},
            max_retries=1,
            count_blocks=False,
        )
        if isinstance(payload, dict):
            data = payload.get("data")
            seller_obj = data.get("seller") if isinstance(data, dict) else None
            if isinstance(seller_obj, dict) and isinstance(seller_obj.get("is_official"), bool):
                is_official = seller_obj["is_official"]
                self._seller_official_cache[seller_id] = is_official
                return is_official

        # Unknown status stays NULL instead of guessing from seller name.
        self._seller_official_cache[seller_id] = None
        return None

    def _fetch_listing_ids(
        self,
        category: ProductCategory,
        seen_product_ids: set[int],
        *,
        target_needed: int | None = None,
    ) -> list[int]:
        needed = self._target_per_category if target_needed is None else target_needed
        if needed <= 0:
            return []
        candidate_limit = needed + max(40, needed // 2)
        candidate_ids: list[int] = []
        seen_in_listing = set(seen_product_ids)
        primary_cat_id = CATEGORY_CONFIG[category][0]
        sources = [CATEGORY_CONFIG[category]]
        if self._hybrid_discovery:
            sources.extend(EXTRA_CATEGORY_SOURCES.get(category, ()))

        def scan(
            cat_id: int,
            url_key: str,
            extra_params: dict[str, Any],
            max_pages: int,
            cap: int,
        ) -> None:
            for page in range(1, max_pages + 1):
                if len(candidate_ids) >= cap:
                    return
                payload = self._get_json(
                    TIKI_LISTINGS_URL,
                    params={
                        "limit": LISTING_PAGE_SIZE,
                        "page": page,
                        "category": cat_id,
                        "urlKey": url_key,
                        "sort": DEFAULT_LISTING_SORT,
                        **extra_params,
                    },
                )
                if payload is None:
                    break

                items = payload.get("data")
                if not isinstance(items, list) or not items:
                    break

                for item in items:
                    if not isinstance(item, dict):
                        continue
                    pid = _parse_positive_int(item.get("id"))
                    if pid is None or pid in seen_in_listing:
                        continue
                    name = item.get("name")
                    if _is_excluded_name(name):
                        continue
                    if category == ProductCategory.MECHANICAL_KEYBOARD and cat_id != primary_cat_id:
                        # shortcut: substring match on listing name; tighten if non-keyboard leaks
                        if not isinstance(name, str) or not any(
                            term in name.lower() for term in KEYBOARD_SCOPE_TERMS
                        ):
                            continue
                    listing_price = item.get("price")
                    if (
                        not isinstance(listing_price, bool)
                        and isinstance(listing_price, int | float)
                        and listing_price > 0
                        and not _in_price_range(listing_price, category)
                    ):
                        continue
                    seen_in_listing.add(pid)
                    candidate_ids.append(pid)
                    if len(candidate_ids) >= cap:
                        return

                paging = payload.get("paging")
                last_page = (
                    _parse_positive_int(paging.get("last_page"))
                    if isinstance(paging, dict)
                    else None
                )
                if last_page is not None and page >= last_page:
                    break

        if self._hybrid_discovery:
            targeted_cap = needed // 2
            if targeted_cap > 0:
                for brand in OVERLAP_BRAND_QUERIES.get(category, ()):
                    if len(candidate_ids) >= targeted_cap:
                        break
                    for cat_id, url_key in sources:
                        if len(candidate_ids) >= targeted_cap:
                            break
                        scan(
                            cat_id,
                            url_key,
                            {"q": brand},
                            MAX_TARGETED_PAGES_PER_BRAND,
                            targeted_cap,
                        )

        for cat_id, url_key in sources:
            if len(candidate_ids) >= candidate_limit:
                break
            scan(cat_id, url_key, {}, MAX_LISTING_PAGES, candidate_limit)

        return candidate_ids

    def _fetch_product_detail(
        self,
        product_id: int,
        category: ProductCategory,
        crawl_date: date,
    ) -> TikiProduct | None:
        detail = self._get_json(TIKI_PRODUCT_URL.format(product_id=product_id))
        if detail is None:
            return None

        inventory_status = detail.get("inventory_status")
        if inventory_status is not None and str(inventory_status).strip().lower() != "available":
            logger.warning(
                "Skipping product_id=%d: inventory_status=%r",
                product_id,
                inventory_status,
            )
            return None

        stock_item = detail.get("stock_item")
        if isinstance(stock_item, dict):
            qty = stock_item.get("qty")
            if not isinstance(qty, bool) and isinstance(qty, int | float) and qty <= 0:
                logger.warning("Skipping product_id=%d: stock_item.qty=%s", product_id, qty)
                return None

        current_seller = detail.get("current_seller")
        if not isinstance(current_seller, dict) or not current_seller:
            logger.warning("Skipping product_id=%d: missing current_seller", product_id)
            return None

        price = detail.get("price")
        if isinstance(price, bool) or not isinstance(price, int | float) or price <= 0:
            logger.warning("Skipping product_id=%d: non-positive price=%r", product_id, price)
            return None
        if not _in_price_range(price, category):
            logger.debug(
                "Skipping product_id=%d: price=%s out of range for %s",
                product_id,
                price,
                category.value,
            )
            return None
        if _is_excluded_name(detail.get("name")):
            logger.debug("Skipping product_id=%d: excluded keyword in name", product_id)
            return None

        seller_id = _parse_positive_int(current_seller.get("id"))
        spid = _parse_positive_int(current_seller.get("product_id"))
        raw_seller_name = current_seller.get("name")
        seller_name = raw_seller_name.strip() if isinstance(raw_seller_name, str) else ""
        if seller_id is None or spid is None or not seller_name:
            logger.warning(
                "Skipping product_id=%d: incomplete current_seller metadata", product_id
            )
            return None

        raw_orig = detail.get("original_price")
        if raw_orig is None or (
            not isinstance(raw_orig, bool)
            and isinstance(raw_orig, int | float)
            and raw_orig <= 0
        ):
            original_price = None
        else:
            original_price = raw_orig

        brand = detail.get("brand")
        brand_name = (
            brand.get("name")
            if isinstance(brand, dict) and brand.get("name")
            else detail.get("brand_name")
        )

        is_official = self._is_official_store(detail, current_seller, seller_id)

        record = {
            "product_id": _parse_positive_int(detail.get("id")) or product_id,
            "spid": spid,
            "name": detail.get("name"),
            "brand_name": brand_name,
            "category": category.value,
            "price": price,
            "original_price": original_price,
            "discount_rate": detail.get("discount_rate"),
            "quantity_sold": detail.get("quantity_sold"),
            "rating_average": detail.get("rating_average"),
            "review_count": detail.get("review_count"),
            "seller_id": seller_id,
            "seller_name": seller_name,
            "is_official_store": is_official,
            "crawl_date": crawl_date,
        }
        try:
            return TikiProduct.model_validate(record)
        except ValidationError as exc:
            logger.warning("Skipping product_id=%d validation error: %s", product_id, exc)
            return None

    def _fetch_reviews(
        self,
        product: TikiProduct,
        crawl_date: date,
        seen_review_ids: set[int],
    ) -> list[TikiReview]:
        if product.review_count == 0:
            return []

        collected: list[TikiReview] = []
        for page in range(1, self._max_review_pages + 1):
            payload = self._get_json(
                TIKI_REVIEWS_URL,
                params={
                    "product_id": product.product_id,
                    "spid": product.spid,
                    "limit": REVIEW_PAGE_SIZE,
                    "page": page,
                },
            )
            if payload is None:
                break

            items = payload.get("data")
            if not isinstance(items, list) or not items:
                break

            for raw in items:
                if not isinstance(raw, dict):
                    continue
                rid = _parse_positive_int(raw.get("id"))
                if rid is None or rid in seen_review_ids:
                    continue

                seller_obj = raw.get("seller")
                seller_id = (
                    _parse_positive_int(seller_obj.get("id"))
                    if isinstance(seller_obj, dict)
                    else None
                )
                rev_spid = _parse_positive_int(raw.get("spid")) or product.spid

                # Explicitly pass only non-PII fields; omit created_by/customer_id/buyer fields.
                candidate = {
                    "review_id": rid,
                    "product_id": _parse_positive_int(raw.get("product_id")) or product.product_id,
                    "spid": rev_spid,
                    "seller_id": seller_id,
                    "review_rating": raw.get("rating"),
                    "review_content": raw.get("content"),
                    "review_created_at": raw.get("created_at"),
                    "crawl_date": crawl_date,
                }
                try:
                    review = TikiReview.model_validate(candidate)
                except ValidationError as exc:
                    logger.debug("Skipping review_id=%d validation error: %s", rid, exc)
                    continue

                seen_review_ids.add(rid)
                collected.append(review)
                if len(collected) >= self._max_reviews_per_product:
                    return collected

            paging = payload.get("paging")
            last_page = (
                _parse_positive_int(paging.get("last_page"))
                if isinstance(paging, dict)
                else None
            )
            if last_page is not None and page >= last_page:
                break

        return collected

    def run(
        self,
        *,
        crawl_date: date,
        categories: Sequence[ProductCategory] | None = None,
        skip_reviews: bool = False,
        output_dir: Path = DEFAULT_OUTPUT_DIR,
        resume: bool = False,
    ) -> ExtractionResult:
        """Execute 2-stage (or 3-stage with reviews) extraction and write Parquet outputs."""
        selected_categories = list(categories) if categories else list(ProductCategory)
        partition_dir = output_dir / f"crawl_date={crawl_date.isoformat()}"
        products_file = partition_dir / "products.parquet"
        reviews_file = partition_dir / "reviews.parquet"

        seen_product_ids: set[int] = set()
        seen_review_ids: set[int] = set()
        products: list[TikiProduct] = []
        reviews: list[TikiReview] = []
        existing_counts: Counter[ProductCategory] = Counter()
        products_path: Path | None = None
        reviews_path: Path | None = None

        if resume and products_file.exists():
            products = _read_existing_products(products_file)
            seen_product_ids = {p.product_id for p in products}
            existing_counts = Counter(p.category for p in products)
            products_path = products_file
            if not skip_reviews and reviews_file.exists():
                reviews = _read_existing_reviews(reviews_file)
                seen_review_ids = {r.review_id for r in reviews}
                reviews_path = reviews_file

        for idx, category in enumerate(selected_categories):
            needed = self._target_per_category - existing_counts[category]
            if needed <= 0:
                logger.info(
                    "Skipping category=%s: already has %d/%d products",
                    category.value,
                    existing_counts[category],
                    self._target_per_category,
                )
                continue

            logger.info("Stage 1 listings for category=%s (need %d)", category.value, needed)
            candidate_ids = self._fetch_listing_ids(
                category,
                seen_product_ids,
                target_needed=needed,
            )

            cat_products: list[TikiProduct] = []
            logger.info(
                "Stage 2 details for category=%s (%d candidate IDs)",
                category.value,
                len(candidate_ids),
            )
            for pid in candidate_ids:
                if len(cat_products) >= needed:
                    break
                if pid in seen_product_ids:
                    continue
                seen_product_ids.add(pid)
                product = self._fetch_product_detail(pid, category, crawl_date)
                if product is not None:
                    if product.product_id != pid and product.product_id in seen_product_ids:
                        continue
                    seen_product_ids.add(product.product_id)
                    cat_products.append(product)

            if cat_products:
                products.extend(cat_products)
                # Persist after each category so a later block does not wipe prior work.
                products_path = _write_products_parquet(
                    products=products,
                    output_dir=output_dir,
                    crawl_date=crawl_date,
                )

            if not skip_reviews and cat_products:
                logger.info(
                    "Stage 3 reviews for category=%s (%d products)",
                    category.value,
                    len(cat_products),
                )
                new_reviews: list[TikiReview] = []
                for product in cat_products:
                    new_reviews.extend(self._fetch_reviews(product, crawl_date, seen_review_ids))
                if new_reviews:
                    reviews.extend(new_reviews)
                    reviews_path = _write_reviews_parquet(
                        reviews=reviews,
                        output_dir=output_dir,
                        crawl_date=crawl_date,
                    )

            if idx < len(selected_categories) - 1:
                self._sleep_fn(random.uniform(5.0, 8.0))

        if not products:
            raise TikiExtractionError(
                f"Extracted 0 valid Tiki products for crawl_date={crawl_date.isoformat()}."
            )

        if products_path is None:
            products_path = _write_products_parquet(
                products=products,
                output_dir=output_dir,
                crawl_date=crawl_date,
            )
        return ExtractionResult(
            crawl_date=crawl_date,
            products=products,
            reviews=reviews,
            products_path=products_path,
            reviews_path=reviews_path,
        )

    def run_reviews_only(
        self,
        *,
        crawl_date: date,
        categories: Sequence[ProductCategory] | None = None,
        output_dir: Path = DEFAULT_OUTPUT_DIR,
        mapping_path: Path | None = DEFAULT_MAPPING_PATH,
        resume: bool = False,
    ) -> ExtractionResult:
        """Skip Stage 1/2 and crawl Stage 3 reviews directly from existing products.parquet."""
        partition_dir = output_dir / f"crawl_date={crawl_date.isoformat()}"
        products_path = partition_dir / "products.parquet"
        reviews_file = partition_dir / "reviews.parquet"
        if not products_path.exists():
            raise TikiExtractionError(
                f"Missing products file for {crawl_date.isoformat()}: {products_path}. "
                "Run product extraction (Step A) first."
            )

        selected = set(categories) if categories else set(ProductCategory)
        seen_pids: set[int] = set()
        eligible_products: list[TikiProduct] = []
        for product in _read_existing_products(products_path):
            if product.product_id in seen_pids:
                continue
            seen_pids.add(product.product_id)
            if product.category not in selected or product.review_count == 0:
                continue
            if not _in_price_range(product.price, product.category) or _is_excluded_name(
                product.name
            ):
                continue
            eligible_products.append(product)

        mapped_ids = _load_mapped_tiki_ids(mapping_path)
        if mapped_ids:
            eligible_products.sort(key=lambda item: 0 if item.product_id in mapped_ids else 1)

        reviews: list[TikiReview] = []
        seen_review_ids: set[int] = set()
        done_product_ids: set[int] = set()
        reviews_path: Path | None = None
        if resume and reviews_file.exists():
            reviews = _read_existing_reviews(reviews_file)
            seen_review_ids = {r.review_id for r in reviews}
            # shortcut: skips product_ids that already yielded >=1 review; 0-text products re-check
            done_product_ids = {r.product_id for r in reviews}
            reviews_path = reviews_file

        logger.info(
            "Stage 3 reviews-only for %s: %d eligible products (%d mapped prioritized)",
            crawl_date.isoformat(),
            len(eligible_products),
            sum(1 for p in eligible_products if p.product_id in mapped_ids),
        )
        dirty = False
        processed = 0
        try:
            for product in eligible_products:
                if product.product_id in done_product_ids:
                    continue
                new_reviews = self._fetch_reviews(product, crawl_date, seen_review_ids)
                processed += 1
                if new_reviews:
                    reviews.extend(new_reviews)
                    dirty = True
                if dirty and processed % REVIEW_FLUSH_INTERVAL == 0:
                    reviews_path = _write_reviews_parquet(
                        reviews=reviews,
                        output_dir=output_dir,
                        crawl_date=crawl_date,
                    )
                    dirty = False
        finally:
            if dirty and reviews:
                reviews_path = _write_reviews_parquet(
                    reviews=reviews,
                    output_dir=output_dir,
                    crawl_date=crawl_date,
                )

        return ExtractionResult(
            crawl_date=crawl_date,
            products=[],
            reviews=reviews,
            products_path=products_path,
            reviews_path=reviews_path,
        )


def _write_parquet_atomic(table: pa.Table, destination: Path) -> None:
    destination.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = destination.with_suffix(".parquet.tmp")
    try:
        pq.write_table(table, tmp_path)
        tmp_path.replace(destination)
    except Exception:
        tmp_path.unlink(missing_ok=True)
        raise


def _write_products_parquet(
    *,
    products: Sequence[TikiProduct],
    output_dir: Path,
    crawl_date: date,
) -> Path:
    products_path = output_dir / f"crawl_date={crawl_date.isoformat()}" / "products.parquet"
    product_table = pa.Table.from_pylist(
        [item.model_dump() for item in products],
        schema=TIKI_PRODUCT_ARROW_SCHEMA,
    )
    _write_parquet_atomic(product_table, products_path)
    return products_path


def _write_reviews_parquet(
    *,
    reviews: Sequence[TikiReview],
    output_dir: Path,
    crawl_date: date,
) -> Path:
    reviews_path = output_dir / f"crawl_date={crawl_date.isoformat()}" / "reviews.parquet"
    review_table = pa.Table.from_pylist(
        [item.model_dump() for item in reviews],
        schema=TIKI_REVIEW_ARROW_SCHEMA,
    )
    _write_parquet_atomic(review_table, reviews_path)
    return reviews_path


def write_bronze_parquet(
    *,
    products: Sequence[TikiProduct],
    reviews: Sequence[TikiReview],
    output_dir: Path,
    crawl_date: date,
) -> tuple[Path, Path | None]:
    """Write validated Tiki records to crawl_date-partitioned Parquet files."""
    products_path = _write_products_parquet(
        products=products,
        output_dir=output_dir,
        crawl_date=crawl_date,
    )
    reviews_path = (
        _write_reviews_parquet(
            reviews=reviews,
            output_dir=output_dir,
            crawl_date=crawl_date,
        )
        if reviews
        else None
    )
    return products_path, reviews_path


def extract_tiki(
    *,
    crawl_date: date | None = None,
    categories: Sequence[ProductCategory] | None = None,
    skip_reviews: bool = False,
    output_dir: Path = DEFAULT_OUTPUT_DIR,
    client: httpx.Client | None = None,
    transport: httpx.BaseTransport | None = None,
    sleep_fn: Callable[[float], None] = time.sleep,
    target_per_category: int = DEFAULT_TARGET_PER_CATEGORY,
    resume: bool = False,
    hybrid_discovery: bool = False,
) -> ExtractionResult:
    """Convenience entrypoint for programmatic and test invocations."""
    resolved_date = default_crawl_date() if crawl_date is None else crawl_date
    with TikiExtractor(
        client=client,
        transport=transport,
        sleep_fn=sleep_fn,
        target_per_category=target_per_category,
        hybrid_discovery=hybrid_discovery,
    ) as extractor:
        return extractor.run(
            crawl_date=resolved_date,
            categories=categories,
            skip_reviews=skip_reviews,
            output_dir=output_dir,
            resume=resume,
        )


def extract_tiki_reviews(
    *,
    crawl_date: date | None = None,
    categories: Sequence[ProductCategory] | None = None,
    output_dir: Path = DEFAULT_OUTPUT_DIR,
    mapping_path: Path | None = DEFAULT_MAPPING_PATH,
    resume: bool = False,
    client: httpx.Client | None = None,
    transport: httpx.BaseTransport | None = None,
    sleep_fn: Callable[[float], None] = time.sleep,
    max_review_pages: int = MAX_REVIEW_PAGES,
    max_reviews_per_product: int = MAX_REVIEWS_PER_PRODUCT,
) -> ExtractionResult:
    """Convenience entrypoint for Stage-3-only review extraction from products.parquet."""
    resolved_date = default_crawl_date() if crawl_date is None else crawl_date
    with TikiExtractor(
        client=client,
        transport=transport,
        sleep_fn=sleep_fn,
        max_review_pages=max_review_pages,
        max_reviews_per_product=max_reviews_per_product,
    ) as extractor:
        return extractor.run_reviews_only(
            crawl_date=resolved_date,
            categories=categories,
            output_dir=output_dir,
            mapping_path=mapping_path,
            resume=resume,
        )


def _build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Extract Tiki Bronze products and reviews.")
    parser.add_argument(
        "--crawl-date",
        default=None,
        help="Crawl partition date in YYYY-MM-DD (default: today in UTC+7).",
    )
    review_mode = parser.add_mutually_exclusive_group()
    review_mode.add_argument(
        "--skip-reviews",
        action="store_true",
        help="Skip Stage 3 review extraction.",
    )
    review_mode.add_argument(
        "--reviews-only",
        action="store_true",
        help="Skip Stage 1/2 and crawl Stage 3 reviews from existing products.parquet.",
    )
    parser.add_argument(
        "--categories",
        nargs="+",
        default=None,
        help="Subset of ProductCategory values to extract (default: all 5 categories).",
    )
    parser.add_argument(
        "--target-per-category",
        type=int,
        default=DEFAULT_TARGET_PER_CATEGORY,
        help=f"Target valid products per category (default: {DEFAULT_TARGET_PER_CATEGORY}).",
    )
    parser.add_argument(
        "--resume",
        action="store_true",
        help="Resume from existing crawl_date Parquet outputs without duplicating records.",
    )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    """CLI entrypoint for Tiki Bronze ingestion."""
    if not logging.getLogger().handlers:
        logging.basicConfig(
            level=logging.INFO,
            format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
        )
    parser = _build_arg_parser()
    args = parser.parse_args(argv)
    if args.target_per_category < 1:
        parser.error("--target-per-category must be >= 1.")
    try:
        crawl_date = parse_crawl_date(args.crawl_date)
        categories = parse_categories(args.categories)
    except ValueError as exc:
        parser.error(str(exc))

    try:
        if args.reviews_only:
            result = extract_tiki_reviews(
                crawl_date=crawl_date,
                categories=categories,
                resume=args.resume,
            )
            logger.info(
                "Review-only extraction complete for %s: %d reviews -> %s",
                result.crawl_date.isoformat(),
                len(result.reviews),
                result.reviews_path,
            )
            return 0

        result = extract_tiki(
            crawl_date=crawl_date,
            categories=categories,
            skip_reviews=args.skip_reviews,
            target_per_category=args.target_per_category,
            resume=args.resume,
            hybrid_discovery=True,
        )
    except TikiExtractionError as exc:
        logger.error("Tiki extraction failed: %s", exc)
        return 1

    counts = Counter(p.category.value for p in result.products)
    logger.info(
        "Extraction complete for %s: %d products (%s), %d reviews -> %s",
        result.crawl_date.isoformat(),
        len(result.products),
        dict(counts),
        len(result.reviews),
        result.products_path,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
