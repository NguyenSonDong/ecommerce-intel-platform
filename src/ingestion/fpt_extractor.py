
# FPT Shop retail product crawler
# Compatible with the RetailProduct / ProductCategory contract used by retail_extractor.py.
# Dependencies are intentionally limited to those already used by retail_extractor.py.
# Product detail pages are fetched concurrently with a conservative worker pool.

import argparse
import json
import logging
import os
import re
import shutil
import sys
import tempfile
import time
import unicodedata
from collections import Counter
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime
from pathlib import Path
from urllib.parse import urljoin, urlparse, unquote
from zoneinfo import ZoneInfo

import httpx
import pandas as pd
from bs4 import BeautifulSoup
from pydantic import ValidationError

try:
    from src.ingestion.schemas import ProductCategory, RetailProduct, RetailSource
except ModuleNotFoundError as error:
    if error.name != "src":
        raise
    from schemas import ProductCategory, RetailProduct, RetailSource

try:
    from playwright.sync_api import sync_playwright
except ImportError:
    sync_playwright = None


# ============================================================
# 1. CONFIGURATION
# ============================================================

BASE_URL = "https://fptshop.com.vn"

# Same five business categories and enum values as retail_extractor.py.
CATEGORY_CONFIG = {
    "Tai nghe không dây": (
        "https://fptshop.com.vn/phu-kien/tai-nghe/bluetooth",
        ProductCategory.WIRELESS_EARBUDS,
    ),
    "Sạc dự phòng": (
        "https://fptshop.com.vn/phu-kien/sac-du-phong",
        ProductCategory.POWER_BANK,
    ),
    "Chuột không dây": (
        "https://fptshop.com.vn/phu-kien/chuot/chuot-khong-day",
        ProductCategory.WIRELESS_MOUSE,
    ),
    "Bàn phím cơ / Bàn phím không dây": (
        "https://fptshop.com.vn/phu-kien/ban-phim",
        ProductCategory.MECHANICAL_KEYBOARD,
    ),
    "Loa Bluetooth mini": (
        "https://fptshop.com.vn/phu-kien/loa/loa-bluetooth",
        ProductCategory.MINI_BLUETOOTH_SPEAKER,
    ),
}

CATEGORY_URLS = {name: config[0] for name, config in CATEGORY_CONFIG.items()}
CATEGORY_VALUES = {name: config[1].value for name, config in CATEGORY_CONFIG.items()}

# FPT-specific wide sanity bounds. The catalog includes valid devices below
# 200,000 VND, so the older CellphoneS minimums would reject real products.
CATEGORY_PRICE_RANGES = {
    "Tai nghe không dây": (10_000, 30_000_000),
    "Sạc dự phòng": (10_000, 15_000_000),
    "Chuột không dây": (10_000, 20_000_000),
    "Bàn phím cơ / Bàn phím không dây": (10_000, 20_000_000),
    "Loa Bluetooth mini": (10_000, 50_000_000),
}

OUTPUT_FIELDS = [
    "retail_source",
    "retail_sku",
    "product_name",
    "brand_name",
    "category",
    "sale_price",
    "listed_price",
    "promo_label",
    "in_stock_status",
    "product_url",
    "crawl_date",
]

DEFAULT_OUTPUT_DIR = Path("data/bronze")
DEFAULT_DEBUG_DIR = Path("data/debug/fpt_extractor")
MIN_PRODUCTS_PER_CATEGORY = 5
TIMEOUT = 30
MAX_WORKERS = 4  # Conservative concurrency to reduce the risk of HTTP 429
MAX_LOAD_MORE_CLICKS = 150
MAX_NO_GROWTH_CLICKS = 3
LOAD_MORE_TIMEOUT_MS = 12000

HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/131.0.0.0 Safari/537.36"
    ),
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
    "Accept-Language": "vi-VN,vi;q=0.9,en-US;q=0.8,en;q=0.7",
    "Referer": BASE_URL,
}

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
)
logger = logging.getLogger("fpt_extractor")


# ============================================================
# 2. GENERAL HELPERS
# ============================================================

def get_crawl_date():
    return datetime.now(ZoneInfo("Asia/Ho_Chi_Minh")).strftime("%Y-%m-%d")


def clean_text(value):
    if value is None:
        return None
    value = re.sub(r"\s+", " ", str(value)).strip()
    return value or None


def normalize_url(url):
    if not url:
        return None
    url = urljoin(BASE_URL, str(url).strip())
    parsed = urlparse(url)
    if parsed.scheme not in ("http", "https"):
        return None
    if parsed.netloc.lower() not in ("fptshop.com.vn", "www.fptshop.com.vn"):
        return None
    # Remove tracking query and fragment for stable product identity.
    return parsed._replace(query="", fragment="").geturl()


def extract_slug(url):
    path = urlparse(url).path.rstrip("/")
    return unquote(path.rsplit("/", 1)[-1]) or "unknown"


def parse_price(value):
    if value is None:
        return None
    if isinstance(value, (int, float)):
        return int(value) if value >= 0 else None
    text = str(value).strip()
    if not text:
        return None
    # FPT Shop prices are displayed in VND. Avoid interpreting decimal prices.
    digits = re.sub(r"[^0-9]", "", text)
    if not digits:
        return None
    try:
        return int(digits)
    except ValueError:
        return None


def get_first_text(soup, selectors):
    for selector in selectors:
        element = soup.select_one(selector)
        if element:
            value = clean_text(element.get_text(" ", strip=True))
            if value:
                return value
    return None


def category_slug(category):
    # Keep ASCII-only folder names stable on Windows.
    mapping = {
        "Tai nghe không dây": "tai_nghe_khong_day",
        "Sạc dự phòng": "sac_du_phong",
        "Chuột không dây": "chuot_khong_day",
        "Bàn phím cơ / Bàn phím không dây": "ban_phim",
        "Loa Bluetooth mini": "loa_bluetooth_mini",
    }
    return mapping.get(category, "category")


def limit_reached(count, limit):
    return limit is not None and count >= limit


def save_debug_response(debug_dir, url, content):
    debug_dir.mkdir(parents=True, exist_ok=True)
    filename = re.sub(r"[^a-zA-Z0-9._-]+", "_", extract_slug(url)) or "page"
    (debug_dir / f"{filename}.html").write_text(content, encoding="utf-8")


# ============================================================
# 3. HTTP AND BROWSER
# ============================================================

def looks_like_antibot_page(html):
    """Detect an actual challenge/denial page, not incidental script strings."""
    if not html:
        return True

    sample = html[:250_000].casefold()
    explicit_patterns = (
        r"<title[^>]*>\s*(?:access denied|attention required|security check|captcha)\s*</title>",
        r"<h1[^>]*>\s*(?:access denied|verify you are human|robot check)\s*</h1>",
        r"id=[\"']cf-challenge-running[\"']",
        r"class=[\"'][^\"']*cf-browser-verification",
        r"/_sec/cp_challenge/",
    )
    return any(re.search(pattern, sample, flags=re.IGNORECASE) for pattern in explicit_patterns)


def fetch_html(client, url, debug_dir=None):
    try:
        response = client.get(url)
        if response.status_code in (403, 429):
            logger.warning(
                "FPT Shop blocked/rate-limited %s | HTTP %s",
                url,
                response.status_code,
            )
            return None
        response.raise_for_status()
        html = response.text
        if not html or len(html) < 500:
            logger.warning("HTML response too short: %s", url)
            return None
        if looks_like_antibot_page(html):
            logger.warning("Explicit anti-bot challenge detected: %s", url)
            return None
        if debug_dir:
            save_debug_response(debug_dir, url, html)
        return html
    except httpx.HTTPError as error:
        logger.warning("HTTP request failed: %s | %s", url, error)
        return None


def configure_playwright_temp_dir():
    temp_dir = Path.cwd() / "data" / "debug" / "fpt_extractor" / "playwright_tmp"
    temp_dir.mkdir(parents=True, exist_ok=True)
    temp_path = str(temp_dir)
    for variable in ("TEMP", "TMP", "TMPDIR"):
        os.environ[variable] = temp_path
    tempfile.tempdir = temp_path


def launch_browser(playwright):
    chrome_candidates = [
        shutil.which("chrome"),
        Path("C:/Program Files/Google/Chrome/Application/chrome.exe"),
        Path("C:/Program Files (x86)/Google/Chrome/Application/chrome.exe"),
    ]
    chrome_path = next(
        (str(path) for path in chrome_candidates if path and Path(path).is_file()),
        None,
    )
    options = {"headless": True}
    if chrome_path:
        options["executable_path"] = chrome_path
    return playwright.chromium.launch(**options)


def block_heavy_resources(page):
    """Skip images, fonts and media because they are not needed for extraction."""
    blocked_types = {"image", "font", "media"}

    def handle_route(route):
        if route.request.resource_type in blocked_types:
            route.abort()
        else:
            route.continue_()

    page.route("**/*", handle_route)
    return page


def new_listing_page(browser):
    page = browser.new_page(
        user_agent=HEADERS["User-Agent"],
        locale="vi-VN",
        viewport={"width": 1440, "height": 900},
    )
    return block_heavy_resources(page)


def new_detail_page(browser):
    page = browser.new_page(
        user_agent=HEADERS["User-Agent"],
        locale="vi-VN",
    )
    return block_heavy_resources(page)


# ============================================================
# 4. JSON-LD
# ============================================================

def collect_jsonld_objects(soup):
    objects = []

    def walk(item):
        if isinstance(item, dict):
            objects.append(item)
            for value in item.values():
                walk(value)
        elif isinstance(item, list):
            for value in item:
                walk(value)

    for script in soup.select('script[type="application/ld+json"]'):
        raw = script.string or script.get_text()
        if not raw:
            continue
        try:
            walk(json.loads(raw))
        except json.JSONDecodeError:
            logger.debug("Invalid JSON-LD block skipped")
    return objects


def find_product_jsonld(objects):
    for item in objects:
        item_type = item.get("@type", [])
        if isinstance(item_type, str):
            item_type = [item_type]
        if any(str(value).casefold() == "product" for value in item_type):
            return item
    return {}


def extract_jsonld_brand(product):
    brand = product.get("brand")
    if isinstance(brand, dict):
        return clean_text(brand.get("name"))
    if isinstance(brand, str):
        return clean_text(brand)
    return None


def extract_jsonld_offer(product):
    offers = product.get("offers")
    if isinstance(offers, list):
        offers = offers[0] if offers else {}
    if not isinstance(offers, dict):
        offers = {}

    sale_price = parse_price(offers.get("price"))
    if sale_price is None:
        sale_price = parse_price(offers.get("lowPrice"))

    availability = str(offers.get("availability", "")).casefold()
    if "preorder" in availability or "pre-order" in availability:
        stock_status = "pre_order"
    elif "instock" in availability:
        stock_status = "in_stock"
    elif "outofstock" in availability or "soldout" in availability:
        stock_status = "out_of_stock"
    else:
        stock_status = "unknown"
    return sale_price, stock_status


def extract_category_context(soup, product):
    parts = []
    category_value = product.get("category")
    if isinstance(category_value, list):
        parts.extend(str(value) for value in category_value)
    elif isinstance(category_value, dict):
        parts.extend(str(value) for value in category_value.values())
    elif category_value:
        parts.append(str(category_value))

    for selector in ('[aria-label="breadcrumb"]', "nav.breadcrumb", ".breadcrumb", '[itemtype*="BreadcrumbList"]'):
        element = soup.select_one(selector)
        if element:
            parts.append(element.get_text(" ", strip=True))
    for item in collect_jsonld_objects(soup):
        item_type = item.get("@type", [])
        if isinstance(item_type, str):
            item_type = [item_type]
        if "BreadcrumbList" in item_type:
            for entry in item.get("itemListElement", []):
                if isinstance(entry, dict) and entry.get("name"):
                    parts.append(str(entry["name"]))
    return clean_text(" ".join(parts)) or ""


# ============================================================
# 5. CATEGORY FILTERS AND LISTING EXTRACTION
# ============================================================

def fold_text(value):
    """Lowercase and remove Vietnamese diacritics for robust keyword checks."""
    value = clean_text(value) or ""
    normalized = unicodedata.normalize("NFD", value.casefold())
    return "".join(ch for ch in normalized if unicodedata.category(ch) != "Mn")


CATEGORY_LANDING_PATHS = {
    "/phu-kien",
    "/phu-kien/tai-nghe",
    "/phu-kien/tai-nghe/bluetooth",
    "/phu-kien/sac-du-phong",
    "/phu-kien/chuot",
    "/phu-kien/chuot/chuot-khong-day",
    "/phu-kien/ban-phim",
    "/phu-kien/loa",
    "/phu-kien/loa/loa-bluetooth",
}


def is_product_detail_url(url):
    """FPT product details commonly use /phu-kien/<product-slug>.

    Brand/filter pages are often nested, e.g. /phu-kien/tai-nghe/soundcore.
    Requiring exactly one path segment after /phu-kien avoids accepting those
    brand pages as individual products.
    """
    normalized = normalize_url(url)
    if not normalized:
        return False

    parsed = urlparse(normalized)
    path = parsed.path.rstrip("/").casefold()
    if path in CATEGORY_LANDING_PATHS or not path.startswith("/phu-kien/"):
        return False

    parts = [part for part in path.split("/") if part]
    if len(parts) != 2 or parts[0] != "phu-kien":
        return False

    slug = parts[-1]
    if len(slug) < 8:
        return False
    if any(token in slug for token in ("filter", "sort", "page=", "brand-", "hang-")):
        return False
    return True


def category_card_matches(category, url, card_text=""):
    """Use the product URL and its listing-card text to enforce target scope."""
    raw_combined = unicodedata.normalize(
        "NFC", clean_text(f"{url} {card_text}") or ""
    ).casefold()
    combined = fold_text(raw_combined)

    if category == "Tai nghe không dây":
        has_headphone = any(term in combined for term in (
            "tai nghe", "tai-nghe", "earbud", "headphone", "airpods", "galaxy buds",
            "freebuds", "headset", "shokz",
        ))
        wireless = any(term in combined for term in (
            "bluetooth", "khong day", "khong-day", "wireless", "true wireless", "tws",
            "airpods", "buds", "freebuds", "shokz",
        ))
        wired = any(term in combined for term in (
            "tai nghe co day", "tai-nghe-day", "day nhet tai", "jack 3.5", "jack 3,5",
            "corded", "wired",
        ))
        return has_headphone and wireless and not wired

    if category == "Sạc dự phòng":
        return any(term in combined for term in (
            "sac du phong", "sac-du-phong", "pin du phong", "pin-du-phong", "power bank",
        ))

    if category == "Chuột không dây":
        has_mouse = any(term in combined for term in ("chuot", "mouse"))
        wireless = any(term in combined for term in (
            "khong day", "khong-day", "wireless", "bluetooth", "2.4ghz", "2.4 ghz", "receiver",
        ))
        wired = any(term in combined for term in ("chuot co day", "chuot-co-day", "wired mouse"))
        return has_mouse and wireless and not wired

    if category == "Bàn phím cơ / Bàn phím không dây":
        has_keyboard = any(term in combined for term in ("ban phim", "ban-phim", "keyboard"))
        # Do not use folded "co" alone: Vietnamese "cơ" (mechanical) and
        # "có" (wired) become identical after removing accents.
        mechanical = (
            "bàn phím cơ" in raw_combined
            or "ban phim co " in raw_combined
            or "mechanical" in combined
        )
        wireless = any(term in combined for term in (
            "khong day", "khong-day", "wireless", "bluetooth", "2.4ghz", "2.4 ghz",
        ))
        wired_non_mechanical = (
            "bàn phím có dây" in raw_combined
            or "ban phim co day" in raw_combined
        ) and not mechanical
        excluded = any(term in combined for term in (
            "ban phim laptop", "keycap", "phu ban phim", "keyboard cover",
        ))
        return has_keyboard and (mechanical or wireless) and not excluded and not wired_non_mechanical

    if category == "Loa Bluetooth mini":
        has_speaker = any(term in combined for term in ("loa", "speaker"))
        bluetooth = any(term in combined for term in (
            "bluetooth", "khong day", "khong-day", "wireless", "loa-bluetooth",
        ))
        excluded = any(term in combined for term in (
            "karaoke", "micro khong day", "loa vi tinh", "loa may tinh",
        ))
        return has_speaker and bluetooth and not excluded

    return False


def is_candidate_product_url(url, category, card_text=""):
    normalized = normalize_url(url)
    return bool(
        normalized
        and is_product_detail_url(normalized)
        and category_card_matches(category, normalized, card_text)
    )


def _card_text_for_anchor(element):
    """Read nearby card text (title/specs/price), without the whole page text."""
    parts = [element]
    current = element
    for _ in range(7):
        current = current.parent
        if current is None:
            break
        parts.append(current)

    best = ""
    for node in parts:
        text = clean_text(node.get_text(" ", strip=True))
        if not text:
            continue
        if len(text) > 1800:
            continue
        if len(text) > len(best):
            best = text
        has_price = bool(re.search(r"\d[\d.,\s]*\s*(?:đ|₫)", text, flags=re.IGNORECASE))
        if has_price and 15 <= len(text) <= 1200:
            return text
    return best[:1200]


def extract_product_links(soup, category):
    """Extract one-level product-detail links, not nested brand landing pages."""
    found = {}
    for element in soup.select("a[href]"):
        url = normalize_url(element.get("href"))
        if not url or not is_product_detail_url(url):
            continue
        card_text = _card_text_for_anchor(element)
        if category_card_matches(category, url, card_text):
            found.setdefault(url, card_text)

    # Also inspect JSON-LD ItemList URLs; FPT may expose product links there.
    for item in collect_jsonld_objects(soup):
        item_type = item.get("@type", [])
        if isinstance(item_type, str):
            item_type = [item_type]
        if "ItemList" not in item_type:
            continue
        for entry in item.get("itemListElement", []):
            if not isinstance(entry, dict):
                continue
            item_data = entry.get("item", entry)
            candidate = item_data.get("url") if isinstance(item_data, dict) else item_data
            url = normalize_url(candidate)
            name = item_data.get("name", "") if isinstance(item_data, dict) else ""
            if url and is_candidate_product_url(url, category, name):
                found.setdefault(url, clean_text(name) or "")

    return list(found)


# ------------------------------------------------------------
# LOAD MORE: Cơ chế click từ phiên bản trước
# ------------------------------------------------------------

MARK_LOAD_MORE_JS = r"""
() => {
  const norm = t => (t || '').normalize('NFC').replace(/\s+/g, ' ').trim().toLowerCase();
  const label = /^xem thêm(?:\s+\d+(?:[.,]\d+)?\s*(?:sản phẩm|kết quả)?)?$/;
  const excluded = 'footer, article, [class*=comment], [id*=comment], [class*=seo]';

  const visible = el => {
    const r = el.getBoundingClientRect(), s = getComputedStyle(el);
    return r.width > 0 && r.height > 0 &&
      s.visibility !== 'hidden' && s.display !== 'none';
  };

  document.querySelectorAll('[data-fpt-crawler-more]')
    .forEach(el => el.removeAttribute('data-fpt-crawler-more'));

  const matches = Array.from(
    document.querySelectorAll('button,a,div,span')
  ).filter(el =>
    el.childElementCount <= 4 &&
    label.test(norm(el.textContent)) &&
    visible(el) &&
    !el.closest(excluded)
  );

  const inner = matches.filter(el =>
    !matches.some(other => other !== el && el.contains(other))
  );

  if (!inner.length) return false;

  inner[0].setAttribute('data-fpt-crawler-more', '1');
  return true;
}
"""


LISTING_LINKS_JS = r"""
(anchors) => anchors.map(a => {
  let node = a;
  let bestText = (a.innerText || a.textContent || a.getAttribute('title') || '').trim();
  for (let depth = 0; depth < 7 && node; depth += 1, node = node.parentElement) {
    const text = (node.innerText || node.textContent || '').replace(/\s+/g, ' ').trim();
    if (text.length >= 15 && text.length <= 1800 && /[0-9][0-9.,\s]*\s*(đ|₫)/i.test(text)) {
      bestText = text;
      if (text.length <= 1200) break;
    }
  }
  return {href: a.href, text: bestText};
})
"""


def get_listing_product_urls(page, category):
    anchors = page.locator("a[href]").evaluate_all(LISTING_LINKS_JS)
    urls = []
    seen = set()

    for item in anchors:
        if not isinstance(item, dict):
            continue
        url = normalize_url(item.get("href"))
        card_text = item.get("text") or ""
        if (
            url
            and url not in seen
            and is_candidate_product_url(url, category, card_text)
        ):
            seen.add(url)
            urls.append(url)

    return urls


def wait_for_listing_products(page, category, timeout_ms=25000):
    deadline = time.monotonic() + timeout_ms / 1000
    while time.monotonic() < deadline:
        urls = get_listing_product_urls(page, category)
        if urls:
            page.wait_for_timeout(500)
            return get_listing_product_urls(page, category)
        page.wait_for_timeout(400)
    return []


def click_load_more(page):
    try:
        if not page.evaluate(MARK_LOAD_MORE_JS):
            return False

        locator = page.locator(
            '[data-fpt-crawler-more="1"]'
        ).first

        locator.scroll_into_view_if_needed(timeout=4000)

        try:
            locator.click(timeout=4000)
        except Exception:
            locator.evaluate("el => el.click()")

        return True

    except Exception as error:
        logger.debug("Could not click FPT Shop load-more: %s", error)
        return False


def load_all_listing_products(page, category, limit, delay):
    """
    Load listing products by repeatedly clicking the 'Xem thêm' button.

    Stop conditions:
    - Product URL limit reached.
    - Maximum load-more clicks reached.
    - Load-more button cannot be found/clicked.
    - No new product URLs after 3 consecutive clicks.
    """

    urls = wait_for_listing_products(page, category)

    logger.info(
        "Initial listing URLs for %s: %s",
        category,
        len(urls),
    )

    clicks = 0
    no_growth = 0

    while (
        not limit_reached(len(urls), limit)
        and clicks < MAX_LOAD_MORE_CLICKS
    ):
        if not click_load_more(page):
            logger.info(
                "No load-more button found for %s. Stopping listing crawl.",
                category,
            )
            break

        clicks += 1
        previous_count = len(urls)

        logger.info(
            "Clicked load-more button (%s)",
            clicks,
        )

        deadline = (
            time.monotonic()
            + LOAD_MORE_TIMEOUT_MS / 1000
        )

        while time.monotonic() < deadline:
            current = get_listing_product_urls(page, category)

            if len(current) > previous_count:
                # Give the listing a little extra time to finish rendering.
                page.wait_for_timeout(600)
                urls = get_listing_product_urls(page, category)
                break

            page.wait_for_timeout(500)

        else:
            # Refresh the URL list even when the timeout has been reached.
            urls = get_listing_product_urls(page, category)

        if len(urls) <= previous_count:
            no_growth += 1

            logger.warning(
                "Load-more click %s did not add URLs (%s/%s)",
                clicks,
                no_growth,
                MAX_NO_GROWTH_CLICKS,
            )

            if no_growth >= MAX_NO_GROWTH_CLICKS:
                logger.warning(
                    "Stopping because listing did not grow after %s consecutive clicks.",
                    no_growth,
                )
                break

        else:
            no_growth = 0

            logger.info(
                "Load-more click %s: %s -> %s URLs",
                clicks,
                previous_count,
                len(urls),
            )

        if delay:
            page.wait_for_timeout(int(delay * 1000))

    if clicks >= MAX_LOAD_MORE_CLICKS:
        logger.warning(
            "Reached maximum load-more clicks (%s) for %s",
            MAX_LOAD_MORE_CLICKS,
            category,
        )

    return (
        urls[:limit] if limit is not None else urls,
        clicks,
    )


def crawl_category_with_browser(browser, category_url, category, limit, delay, debug_dir):
    page = new_listing_page(browser)
    found = []
    try:
        logger.info("Opening FPT Shop category: %s", category_url)

        response = page.goto(
            category_url,
            wait_until="domcontentloaded",
            timeout=60000,
        )

        if response and response.status >= 400:
            logger.warning(
                "Listing returned HTTP %s: %s",
                response.status,
                category_url,
            )
            return [], 1

        # Do not wait for networkidle: retail sites often keep analytics/polling
        # connections open. Product-link polling below determines readiness.
        page.wait_for_timeout(500)

        page.evaluate("window.scrollTo(0, document.body.scrollHeight)")
        page.wait_for_timeout(400)

        urls, clicks = load_all_listing_products(
            page,
            category,
            limit,
            delay,
        )

        found.extend(urls)

        if not clicks:
            logger.warning(
                "No load-more click on %s; saving screenshot",
                category_url,
            )
            try:
                debug_dir.mkdir(parents=True, exist_ok=True)
                page.screenshot(
                    path=str(debug_dir / "listing_no_load_more.png"),
                    full_page=True,
                )
            except Exception as error:
                logger.debug("Screenshot failed: %s", error)

        save_debug_response(debug_dir, category_url, page.content())

    finally:
        page.close()

    return found[:limit] if limit is not None else found, 1


def crawl_category_listing(client, category_url, category, limit, delay, debug_dir):
    html = fetch_html(client, category_url, debug_dir)
    if not html:
        return [], 0

    soup = BeautifulSoup(html, "lxml")
    urls = extract_product_links(soup, category)

    return (
        urls[:limit] if limit is not None else urls,
        1,
    )


# ============================================================
# 6. PRODUCT DETAIL EXTRACTION
# ============================================================

def extract_brand(soup, product):
    brand = extract_jsonld_brand(product)
    if brand:
        return brand

    return get_first_text(soup, [
        "[itemprop='brand']", ".product-brand", ".brand-name",
        "[class*='brandName']",
    ])


def extract_original_retail_sku(soup, product, product_url):
    sku = clean_text((product or {}).get("sku"))
    if sku:
        return sku

    page_text = soup.get_text(" ", strip=True)
    match = re.search(
        r"(?:No\.?\s*|\()([0-9]{6,})(?:\))?",
        page_text,
        flags=re.IGNORECASE,
    )
    if match:
        return match.group(1)

    return extract_slug(product_url)

def extract_retail_sku(soup, product, product_url):
    """
    Lấy SKU theo cơ chế gốc của website FPT Shop,
    sau đó thêm tiền tố FPT vào trước mã SKU.
    """
    original_sku = extract_original_retail_sku(
        soup,
        product,
        product_url
    )

    if not original_sku:
        return None

    original_sku = str(original_sku).strip()

    if not original_sku:
        return None

    # Bỏ hai số 0 ở đầu nếu mã bắt đầu bằng "00"
    if original_sku.startswith("00"):
        original_sku = original_sku[2:]

    # Tránh thêm tiền tố FPT hai lần
    if original_sku.upper().startswith("FPT"):
        return original_sku

    return f"FPT{original_sku}"

def extract_prices(soup, product):
    sale_price, _ = extract_jsonld_offer(product)

    if sale_price is None:
        # FPT Shop pages commonly expose price in meta/itemprop attributes.
        for selector in (
            "[itemprop='price']",
            "meta[property='product:price:amount']",
            "meta[itemprop='price']",
        ):
            element = soup.select_one(selector)
            if element:
                sale_price = parse_price(
                    element.get("content")
                    or element.get_text(" ", strip=True)
                )
                if sale_price is not None:
                    break

    if sale_price is None:
        sale_price = parse_price(get_first_text(soup, [
            ".price", ".fs-20", ".st-price-main", "[class*='price']",
        ]))

    listed_price = None

    for selector in (
        ".price-old",
        ".st-price-old",
        "[class*='oldPrice']",
        "[class*='price-old']",
        "del",
    ):
        element = soup.select_one(selector)
        if element:
            listed_price = parse_price(element.get_text(" ", strip=True))
            if listed_price is not None:
                break

    # Last fallback for FPT pages where prices are server-rendered as plain text
    # rather than exposed through JSON-LD/meta attributes.
    if sale_price is None:
        body_text = soup.get_text(" ", strip=True)[:6000]

        raw_prices = re.findall(
            r"(?<!\d)(\d{1,3}(?:[.,]\d{3})+|\d+)\s*(?:đ|₫)",
            body_text,
            flags=re.IGNORECASE,
        )

        parsed_prices = [parse_price(value) for value in raw_prices]
        parsed_prices = [
            value for value in parsed_prices
            if value and value > 0
        ]

        if parsed_prices:
            sale_price = parsed_prices[0]

            if (
                listed_price is None
                and len(parsed_prices) > 1
                and parsed_prices[1] >= sale_price
            ):
                listed_price = parsed_prices[1]

    # Match the shared RetailProduct invariant: listed_price must not be
    # lower than sale_price. If the page markup yields an inconsistent value,
    # retain the valid sale price and leave listed_price unknown.
    if listed_price is not None and (
        listed_price <= 0
        or (sale_price is not None and listed_price < sale_price)
    ):
        listed_price = None

    return sale_price, listed_price


def extract_promo_label(soup):
    for selector in (
        ".promotion", ".product-promotion", ".coupon", ".st-promotion",
        "[class*='promotion']", "[class*='Promotion']", "[class*='discount']",
    ):
        element = soup.select_one(selector)
        if element:
            value = clean_text(element.get_text(" ", strip=True))
            if value:
                return value[:500]

    page_text = clean_text(soup.get_text(" ", strip=True)) or ""

    match = re.search(
        r"(giảm\s*\d+\s*%|tiết kiệm\s*[\d.,]+\s*(?:đ|₫)|giảm\s*[\d.,]+\s*(?:đ|₫))",
        page_text,
        flags=re.IGNORECASE,
    )

    return clean_text(match.group(0)) if match else None


def extract_stock_status(soup, product):
    _, jsonld_status = extract_jsonld_offer(product or {})

    if jsonld_status == "in_stock":
        return True

    if jsonld_status in ("out_of_stock", "pre_order"):
        return False

    # Prefer explicit stock or purchase controls over broad page-wide text.
    visible_texts = []

    for selector in (
        "button", "a", "[role='button']", "[class*='stock']", "[class*='Stock']",
        "[class*='availability']", "[class*='Availability']",
        "[class*='buy']", "[class*='cart']",
    ):
        for element in soup.select(selector)[:20]:
            text = clean_text(element.get_text(" ", strip=True))
            if text:
                visible_texts.append(text.casefold())

    focused_text = " ".join(visible_texts)

    if any(term in focused_text for term in (
        "hết hàng", "tạm hết hàng", "ngừng kinh doanh", "không có sẵn",
    )):
        return False

    if any(term in focused_text for term in (
        "đặt trước", "pre-order", "preorder", "sắp về hàng",
    )):
        return False

    if any(term in focused_text for term in (
        "mua ngay", "thêm vào giỏ", "chọn mua", "còn hàng",
    )):
        return True

    return None


def category_matches(product_name, category_context, product_url, category):
    return category_card_matches(
        category,
        product_url,
        f"{product_name or ''} {category_context or ''}",
    )


def extract_product_name(soup, product):
    name = clean_text(product.get("name")) if product else None
    if name:
        return name

    name = get_first_text(soup, [
        "h1", "[itemprop='name']", ".product-name", ".product__name",
        ".st-name", "[class*='productName']",
    ])
    if name:
        return name

    for selector in ("meta[property='og:title']", "meta[name='title']"):
        element = soup.select_one(selector)
        if element and element.get("content"):
            return clean_text(element.get("content"))

    return clean_text(soup.title.get_text(" ", strip=True)) if soup.title else None


def extract_one_product(
    client,
    product_url,
    category,
    browser=None,
    debug_dir=None,
    rejection_callback=None,
    browser_first=False,
):
    def reject(reason):
        logger.info("Rejected product (%s): %s", reason, product_url)

        if rejection_callback:
            rejection_callback(reason, product_url)

        return None

    html = None if browser_first else fetch_html(
        client,
        product_url,
        debug_dir=debug_dir,
    )

    if not html and browser is not None:
        page = new_detail_page(browser)

        try:
            page.goto(
                product_url,
                wait_until="domcontentloaded",
                timeout=60000,
            )
            page.wait_for_timeout(1100)
            html = page.content()

            if debug_dir:
                save_debug_response(debug_dir, product_url, html)

        except Exception as error:
            logger.warning(
                "Browser detail fetch failed: %s | %s",
                product_url,
                error,
            )

        finally:
            page.close()

    if not html:
        return reject("detail_fetch_failed")

    soup = BeautifulSoup(html, "lxml")
    product = find_product_jsonld(collect_jsonld_objects(soup)) or {}
    product_name = extract_product_name(soup, product)

    # Retry rendered HTML if the static response has no usable product identity.
    if (
        not product_name
        or not extract_prices(soup, product)[0]
    ) and browser is not None:

        page = new_detail_page(browser)

        try:
            page.goto(
                product_url,
                wait_until="domcontentloaded",
                timeout=60000,
            )
            page.wait_for_timeout(1100)

            rendered_html = page.content()

            if debug_dir:
                save_debug_response(
                    debug_dir,
                    product_url,
                    rendered_html,
                )

            rendered_soup = BeautifulSoup(rendered_html, "lxml")
            rendered_product = (
                find_product_jsonld(
                    collect_jsonld_objects(rendered_soup)
                ) or {}
            )

            rendered_name = extract_product_name(
                rendered_soup,
                rendered_product,
            )

            if rendered_name:
                html = rendered_html
                soup = rendered_soup
                product = rendered_product
                product_name = rendered_name

        except Exception as error:
            logger.warning(
                "Rendered detail retry failed: %s | %s",
                product_url,
                error,
            )

        finally:
            page.close()

    if not product_name:
        return reject("missing_product_name")

    category_context = extract_category_context(soup, product)

    if not category_matches(
        product_name,
        category_context,
        product_url,
        category,
    ):
        return reject("category_mismatch")

    sale_price, listed_price = extract_prices(soup, product)

    if sale_price is None or sale_price <= 0:
        return reject("missing_or_invalid_sale_price")

    min_price, max_price = CATEGORY_PRICE_RANGES[category]

    if not min_price <= sale_price <= max_price:
        return reject("sale_price_outside_category_range")

    stock_status = extract_stock_status(soup, product)

    if stock_status is None:
        return reject("missing_or_invalid_stock_status")

    sku = extract_retail_sku(
        soup,
        product,
        product_url,
    )

    return {
        "retail_source": RetailSource.FPTSHOP.value,
        "retail_sku": sku,
        "product_name": product_name,
        "brand_name": extract_brand(soup, product),
        "category": CATEGORY_VALUES[category],
        "sale_price": sale_price,
        "listed_price": listed_price,
        "promo_label": extract_promo_label(soup),
        "in_stock_status": stock_status,
        "product_url": product_url,
        "crawl_date": get_crawl_date(),
    }


# ============================================================
# 7. SHARED SCHEMA VALIDATION
# ============================================================

def validate_record(record):
    """Validate against the shared project schema and retain the exact reason."""
    try:
        RetailProduct.model_validate(record)
    except ValidationError as error:
        return False, str(error)
    except (TypeError, ValueError) as error:
        return False, f"{type(error).__name__}: {error}"

    return True, None


# ============================================================
# 8. SAVE CSV / JSON / PARQUET
# ============================================================

def atomic_write_json(data, path):
    temp_path = path.with_suffix(path.suffix + ".tmp")

    temp_path.write_text(
        json.dumps(data, ensure_ascii=False, indent=2),
        encoding="utf-8",
    )

    temp_path.replace(path)


def save_data(records, output_dir, output_format, partial=False):
    output_dir.mkdir(parents=True, exist_ok=True)

    if not records:
        logger.warning("No valid records. No product output was created.")
        return

    df = pd.DataFrame(records, columns=OUTPUT_FIELDS)
    df = df.drop_duplicates(subset=["product_url"], keep="last")

    date_tag = get_crawl_date()
    suffix = "_partial" if partial else ""
    base_name = f"fpt_shop_products_{date_tag}{suffix}"

    if output_format in ("csv", "all"):
        csv_path = output_dir / f"{base_name}.csv"
        temp_path = csv_path.with_suffix(csv_path.suffix + ".tmp")

        df.to_csv(
            temp_path,
            index=False,
            encoding="utf-8-sig",
        )

        temp_path.replace(csv_path)
        logger.info("CSV saved: %s", csv_path)

    if output_format in ("json", "all"):
        json_path = output_dir / f"{base_name}.json"

        atomic_write_json(
            df.to_dict(orient="records"),
            json_path,
        )

        logger.info("JSON saved: %s", json_path)

    if output_format in ("parquet", "all"):
        parquet_path = output_dir / f"{base_name}.parquet"
        temp_path = parquet_path.with_suffix(parquet_path.suffix + ".tmp")

        df.to_parquet(
            temp_path,
            index=False,
            engine="pyarrow",
            compression="snappy",
        )

        temp_path.replace(parquet_path)
        logger.info("Parquet saved: %s", parquet_path)

    logger.info("Total unique valid products: %s", len(df))


# ============================================================
# 9. MAIN PIPELINE AND QUALITY GATE
# ============================================================

def run_extractor(
    limit_per_category=None,
    delay=1.5,
    output_dir=DEFAULT_OUTPUT_DIR,
    output_format="all",
    min_products_per_category=MIN_PRODUCTS_PER_CATEGORY,
    debug_dir=DEFAULT_DEBUG_DIR,
    max_workers=MAX_WORKERS,
    allow_partial=False,
):
    all_records = []
    category_report = {}

    debug_dir.mkdir(parents=True, exist_ok=True)

    if max_workers < 1:
        raise ValueError("max_workers must be at least 1")

    if sync_playwright is None:
        raise RuntimeError(
            "Playwright is not installed in this Python environment: "
            f"{sys.executable}. Run with the project's existing .venv Python."
        )

    http_limits = httpx.Limits(
        max_connections=max_workers,
        max_keepalive_connections=max_workers,
    )

    with httpx.Client(
        headers=HEADERS,
        timeout=TIMEOUT,
        follow_redirects=True,
        limits=http_limits,
    ) as client:

        configure_playwright_temp_dir()

        playwright_manager = sync_playwright()
        playwright = None
        browser = None

        try:
            playwright = playwright_manager.start()
            browser = launch_browser(playwright)

            logger.info("FPT Shop crawler running with Playwright + HTTPX")

            for category, category_url in CATEGORY_URLS.items():
                logger.info("=" * 60)
                logger.info("Starting category: %s", category)

                category_debug_dir = debug_dir / category_slug(category)

                product_urls, pages_visited = crawl_category_with_browser(
                    browser,
                    category_url,
                    category,
                    limit_per_category,
                    delay,
                    category_debug_dir,
                )

                report_entry = {
                    "listing_pages_visited": pages_visited,
                    "product_urls_found": len(product_urls),
                    "products_extracted": 0,
                    "products_rejected_or_failed": 0,
                    "rejection_reasons": {},
                    "rejected_products": [],
                    "urls": product_urls,
                }

                rejection_counts = Counter()
                rejected_products = []

                # ----------------------------------------------------
                # 1) Fetch and parse product pages concurrently via HTTPX
                # ----------------------------------------------------

                def extract_http_product(product_url):
                    local_reasons = []

                    try:
                        record = extract_one_product(
                            client=client,
                            product_url=product_url,
                            category=category,
                            browser=None,
                            debug_dir=category_debug_dir,
                            rejection_callback=lambda reason, url: (
                                local_reasons.append(reason)
                            ),
                        )

                        reason = (
                            local_reasons[0]
                            if local_reasons
                            else None
                        )

                        return product_url, record, reason

                    except Exception:
                        logger.exception(
                            "HTTP worker failed: %s",
                            product_url,
                        )

                        return product_url, None, "worker_exception"

                worker_count = (
                    max(1, min(max_workers, len(product_urls)))
                    if product_urls
                    else 1
                )

                results = {}

                if product_urls:
                    logger.info(
                        "Extracting %s products with %s concurrent workers",
                        len(product_urls),
                        worker_count,
                    )

                    with ThreadPoolExecutor(
                        max_workers=worker_count
                    ) as executor:

                        future_to_url = {
                            executor.submit(
                                extract_http_product,
                                url,
                            ): url
                            for url in product_urls
                        }

                        for completed, future in enumerate(
                            as_completed(future_to_url),
                            start=1,
                        ):
                            product_url = future_to_url[future]

                            try:
                                result_url, record, reason = future.result()

                            except Exception:
                                logger.exception(
                                    "Unexpected worker result error: %s",
                                    product_url,
                                )

                                result_url = product_url
                                record = None
                                reason = "worker_exception"

                            results[result_url] = (record, reason)

                            logger.info(
                                "[HTTP %s/%s] Finished: %s",
                                completed,
                                len(product_urls),
                                result_url,
                            )

                # ----------------------------------------------------
                # 2) Retry only failed fetches / missing product data in browser
                # ----------------------------------------------------

                retryable_urls = [
                    url
                    for url in product_urls
                    if results.get(url, (None, None))[1]
                    in {
                        "detail_fetch_failed",
                        "missing_product_name",
                        "missing_or_invalid_sale_price",
                        "missing_or_invalid_stock_status",
                    }
                ]

                if retryable_urls:
                    logger.info(
                        "Retrying %s products with Playwright fallback",
                        len(retryable_urls),
                    )

                for retry_index, product_url in enumerate(
                    retryable_urls,
                    start=1,
                ):
                    local_reasons = []

                    try:
                        record = extract_one_product(
                            client=client,
                            product_url=product_url,
                            category=category,
                            browser=browser,
                            debug_dir=category_debug_dir,
                            rejection_callback=lambda reason, url: (
                                local_reasons.append(reason)
                            ),
                            browser_first=True,
                        )

                        reason = (
                            local_reasons[0]
                            if local_reasons
                            else None
                        )

                    except Exception:
                        logger.exception(
                            "Playwright retry failed: %s",
                            product_url,
                        )

                        record = None
                        reason = "browser_retry_exception"

                    results[product_url] = (record, reason)

                    logger.info(
                        "[Retry %s/%s] Finished: %s",
                        retry_index,
                        len(retryable_urls),
                        product_url,
                    )

                # ----------------------------------------------------
                # 3) Validate records and build the category quality report
                # ----------------------------------------------------

                for product_url in product_urls:
                    record, reason = results.get(
                        product_url,
                        (None, "worker_exception"),
                    )

                    schema_error = None
                    is_valid = False

                    if record:
                        is_valid, schema_error = validate_record(record)

                    if record and is_valid:
                        all_records.append(record)
                        report_entry["products_extracted"] += 1

                        logger.info(
                            "[VALID] Schema accepted: %s",
                            product_url,
                        )

                    else:
                        report_entry["products_rejected_or_failed"] += 1

                        if record and not is_valid:
                            reason = "schema_validation_failed"

                            logger.error(
                                "[SCHEMA ERROR] %s | %s",
                                product_url,
                                schema_error,
                            )

                        reason = reason or "schema_validation_failed"

                        rejection_counts.update([reason])

                        rejected_entry = {
                            "url": product_url,
                            "reason": reason,
                        }

                        if schema_error:
                            rejected_entry["schema_error"] = schema_error

                        rejected_products.append(rejected_entry)

                report_entry["rejection_reasons"] = dict(rejection_counts)
                report_entry["rejected_products"] = rejected_products

                category_report[category] = report_entry

        finally:
            if browser:
                browser.close()

            if playwright:
                playwright.stop()

    quality_minimum = (
        min(min_products_per_category, limit_per_category)
        if limit_per_category is not None
        else min_products_per_category
    )

    failures = [
        name
        for name, values in category_report.items()
        if values["products_extracted"] < quality_minimum
    ]

    report = {
        "crawl_date": get_crawl_date(),
        "source": "fpt_shop",
        "mode": "playwright_httpx_concurrent",
        "limit_per_category": limit_per_category,
        "max_workers": max_workers,
        "minimum_products_per_category": quality_minimum,
        "categories": category_report,
        "total_valid_products": len(all_records),
        "output_written": False,
    }

    if failures:
        report["quality_gate_failures"] = failures

    quality_path = output_dir / f"fpt_shop_quality_{get_crawl_date()}.json"

    output_dir.mkdir(parents=True, exist_ok=True)

    if failures:
        report["quality_gate_passed"] = False

        if allow_partial and all_records:
            save_data(
                all_records,
                output_dir,
                output_format,
                partial=True,
            )

            report["output_written"] = True
            report["output_type"] = "partial"

            atomic_write_json(report, quality_path)

            logger.warning(
                "Quality gate failed for %s. Partial product files were saved; report: %s",
                ", ".join(failures),
                quality_path,
            )

            return True

        atomic_write_json(report, quality_path)

        logger.error(
            "Quality gate failed for %s. Standard product files were not updated; report: %s",
            ", ".join(failures),
            quality_path,
        )

        return False

    report["quality_gate_passed"] = True

    save_data(
        all_records,
        output_dir,
        output_format,
    )

    report["output_written"] = bool(all_records)
    report["output_type"] = "complete"

    atomic_write_json(report, quality_path)

    logger.info("Quality report saved: %s", quality_path)
    logger.info(
        "FPT Shop extraction completed: %s valid products",
        len(all_records),
    )

    return True


# ============================================================
# 10. COMMAND LINE
# ============================================================

def main():
    parser = argparse.ArgumentParser(
        description="FPT Shop retail product extractor"
    )

    parser.add_argument(
        "--limit-per-category",
        type=int,
        default=0,
        help="Maximum products per category; 0 means crawl until listing is exhausted.",
    )

    parser.add_argument(
        "--delay",
        type=float,
        default=1.5,
        help="Delay after each listing load-more action (seconds).",
    )

    parser.add_argument(
        "--workers",
        type=int,
        default=MAX_WORKERS,
        help="Number of concurrent product HTTP workers (default: 4).",
    )

    parser.add_argument(
        "--output-dir",
        type=Path,
        default=DEFAULT_OUTPUT_DIR,
    )

    parser.add_argument(
        "--format",
        choices=["all", "csv", "json", "parquet"],
        default="all",
    )

    parser.add_argument(
        "--min-products-per-category",
        type=int,
        default=MIN_PRODUCTS_PER_CATEGORY,
        help="Minimum valid products required per category before product outputs are updated.",
    )

    parser.add_argument(
        "--debug-dir",
        type=Path,
        default=DEFAULT_DEBUG_DIR,
    )

    parser.add_argument(
        "--allow-partial",
        action="store_true",
        help="Write valid records to *_partial.csv/json/parquet even when the quality gate fails.",
    )

    args = parser.parse_args()

    if args.limit_per_category < 0:
        parser.error("--limit-per-category cannot be negative")

    if args.delay < 0:
        parser.error("--delay cannot be negative")

    if args.min_products_per_category <= 0:
        parser.error("--min-products-per-category must be positive")

    if args.workers < 1:
        parser.error("--workers must be at least 1")

    success = run_extractor(
        limit_per_category=args.limit_per_category or None,
        delay=args.delay,
        output_dir=args.output_dir,
        output_format=args.format,
        min_products_per_category=args.min_products_per_category,
        debug_dir=args.debug_dir,
        max_workers=args.workers,
        allow_partial=args.allow_partial,
    )

    if not success:
        raise SystemExit(2)


if __name__ == "__main__":
    main()
