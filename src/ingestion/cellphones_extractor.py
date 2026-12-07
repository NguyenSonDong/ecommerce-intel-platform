# Khung crawler chuỗi bán lẻ (CellphoneS/FPT Shop)

import argparse
import hashlib
import json
import logging
import os
import re
import shutil
import sys
import tempfile
import threading
import time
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
    from src.ingestion.schemas import ProductCategory, RetailProduct
except ModuleNotFoundError as error:
    # Direct execution puts src/ingestion on sys.path, not the repository root.
    if error.name != "src":
        raise
    from schemas import ProductCategory, RetailProduct

try:
    from playwright.sync_api import sync_playwright
except ImportError:
    sync_playwright = None


# ============================================================
# 1. CONFIGURATION
# ============================================================

BASE_URL = "https://cellphones.com.vn"

CATEGORY_CONFIG = {
    "Tai nghe không dây": (
        "https://cellphones.com.vn/thiet-bi-am-thanh/tai-nghe/tai-nghe-khong-day.html",
        ProductCategory.WIRELESS_EARBUDS,
    ),
    "Sạc dự phòng": (
        "https://cellphones.com.vn/phu-kien/pin-du-phong.html",
        ProductCategory.POWER_BANK,
    ),
    "Chuột không dây": (
        "https://cellphones.com.vn/phu-kien/chuot-ban-phim-may-tinh/chuot/chuot-khong-day.html",
        ProductCategory.WIRELESS_MOUSE,
    ),
    "Bàn phím cơ / Bàn phím không dây": (
        "https://cellphones.com.vn/phu-kien/chuot-ban-phim-may-tinh/ban-phim.html",
        ProductCategory.MECHANICAL_KEYBOARD,
    ),
    "Loa Bluetooth mini": (
        "https://cellphones.com.vn/thiet-bi-am-thanh/loa/loa-bluetooth.html",
        ProductCategory.MINI_BLUETOOTH_SPEAKER,
    ),
}

CATEGORY_URLS = {name: config[0] for name, config in CATEGORY_CONFIG.items()}
CATEGORY_VALUES = {name: config[1].value for name, config in CATEGORY_CONFIG.items()}
CATEGORY_PRICE_RANGES = {
    "Tai nghe không dây": (200_000, 5_000_000),
    "Sạc dự phòng": (200_000, 3_000_000),
    "Chuột không dây": (200_000, 4_000_000),
    "Bàn phím cơ / Bàn phím không dây": (350_000, 5_000_000),
    "Loa Bluetooth mini": (300_000, 5_000_000),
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
    "crawl_date"
]

SCHEMA_PATH = Path(__file__).with_name("retail_schema.json")

DEFAULT_OUTPUT_DIR = Path("data/bronze")

HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/131.0.0.0 Safari/537.36"
    ),
    "Accept": (
        "text/html,application/xhtml+xml,"
        "application/xml;q=0.9,*/*;q=0.8"
    ),
    "Accept-Language": "vi-VN,vi;q=0.9,en-US;q=0.8,en;q=0.7",
    "Referer": BASE_URL
}

TIMEOUT = 25
MAX_WORKERS = 4
DEFAULT_DEBUG_DIR = Path("data/debug/retail_extractor")
MIN_PRODUCTS_PER_CATEGORY = 5

# --- "Xem thêm" (load-more) tuning -------------------------------------
# Hard safety cap on clicks per listing page (each click adds ~20 products).
MAX_LOAD_MORE_CLICKS = 500
# After a click, how long to wait for new product links to show up.
LOAD_MORE_GROWTH_TIMEOUT_MS = 12000
# Stop after this many consecutive clicks that added nothing.
MAX_NO_GROWTH_CLICKS = 3
# Stop after this many consecutive checks where no button was found.
MAX_NO_BUTTON_CHECKS = 3

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s"
)

logger = logging.getLogger("retail_extractor")


def configure_playwright_temp_dir():
    """Place Playwright temporary artifacts in the writable project workspace."""
    temp_dir = (
        Path(__file__).resolve().parents[2]
        / "data"
        / "debug"
        / "retail_extractor"
        / "playwright_tmp"
    )
    temp_dir.mkdir(parents=True, exist_ok=True)
    temp_path = str(temp_dir)
    for variable in ("TEMP", "TMP", "TMPDIR"):
        os.environ[variable] = temp_path
    tempfile.tempdir = temp_path


def launch_browser(playwright):
    """Launch installed Chrome when Playwright's bundled Chromium is absent."""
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


# ============================================================
# 2. GENERAL HELPERS
# ============================================================

def get_crawl_date():
    """Return current date in Vietnam timezone."""
    return datetime.now(
        ZoneInfo("Asia/Ho_Chi_Minh")
    ).strftime("%Y-%m-%d")


def clean_text(value):
    """Normalize whitespace and remove empty text."""
    if value is None:
        return None

    value = re.sub(r"\s+", " ", str(value))
    value = value.strip()

    return value if value else None


def normalize_url(url):
    """Convert relative URLs to absolute CellphoneS URLs."""
    if not url:
        return None

    url = urljoin(BASE_URL, url.strip())
    parsed = urlparse(url)

    if parsed.scheme not in ("http", "https"):
        return None

    if parsed.netloc.lower() not in (
        "cellphones.com.vn",
        "www.cellphones.com.vn"
    ):
        return None

    # Remove query parameters and fragments.
    return parsed._replace(
        query="",
        fragment=""
    ).geturl()


def extract_slug(url):
    """
    Use URL slug as fallback retail_sku
    when the website does not expose an official SKU.
    """
    path = urlparse(url).path.rstrip("/")
    slug = path.split("/")[-1]

    if slug.endswith(".html"):
        slug = slug[:-5]

    return unquote(slug) or "unknown"


def parse_price(value):
    """
    Convert Vietnamese price strings into VND numbers.

    Examples:
        '2.990.000đ' -> 2990000
        '2,990,000 ₫' -> 2990000
        'Giá: 990.000đ' -> 990000
    """
    if value is None:
        return None

    if isinstance(value, (int, float)):
        return value if value >= 0 else None

    text = str(value).strip()

    if not text:
        return None

    digits = re.sub(r"[^\d]", "", text)

    if not digits:
        return None

    try:
        return int(digits)
    except ValueError:
        return None


def get_first_text(soup, selectors):
    """Try multiple CSS selectors and return the first text."""
    for selector in selectors:
        element = soup.select_one(selector)

        if element:
            value = clean_text(element.get_text(" ", strip=True))

            if value:
                return value

    return None


# ============================================================
# 3. HTTP REQUEST
# ============================================================

def fetch_html(client, url, debug_dir=None):
    """
    Download HTML using HTTPX.

    This crawler does not execute JavaScript.
    It detects common blocking responses instead of
    silently treating them as valid product pages.
    """
    try:
        response = client.get(url)

        if response.status_code in (403, 429):
            logger.warning(
                "Request blocked or rate limited: %s | HTTP %s",
                url,
                response.status_code
            )
            return None

        response.raise_for_status()

        html = response.text

        if not html or len(html) < 500:
            logger.warning("HTML response is too short: %s", url)
            return None

        lower_html = html.lower()

        blocking_markers = [
            "captcha",
            "access denied",
            "verify you are human",
            "robot check"
        ]

        if any(marker in lower_html for marker in blocking_markers):
            logger.warning("Possible anti-bot page: %s", url)
            return None

        if debug_dir:
            save_debug_response(debug_dir, url, html)
        return html

    except httpx.HTTPError as error:
        logger.error("HTTP request failed: %s | %s", url, error)
        return None


def save_debug_response(debug_dir, url, content):
    """Save a response body using a stable, filesystem-safe URL name."""
    debug_dir.mkdir(parents=True, exist_ok=True)
    filename = re.sub(r"[^a-zA-Z0-9._-]+", "_", extract_slug(url))
    if not filename:
        filename = "page"
    (debug_dir / f"{filename}.html").write_text(content, encoding="utf-8")


# ============================================================
# 4. JSON-LD EXTRACTION
# ============================================================

def collect_jsonld_objects(soup):
    """
    Read JSON-LD blocks and recursively collect dictionaries.
    """
    objects = []

    def walk(item):
        if isinstance(item, dict):
            objects.append(item)

            for value in item.values():
                walk(value)

        elif isinstance(item, list):
            for value in item:
                walk(value)

    scripts = soup.select(
        'script[type="application/ld+json"]'
    )

    for script in scripts:
        raw = script.string or script.get_text()

        if not raw:
            continue

        try:
            data = json.loads(raw)
            walk(data)

        except json.JSONDecodeError:
            logger.debug("Invalid JSON-LD block skipped.")

    return objects


def find_product_jsonld(objects):
    """Find a JSON-LD object whose type contains Product."""
    for item in objects:
        item_type = item.get("@type", [])

        if isinstance(item_type, str):
            item_type = [item_type]

        if any(
            str(value).lower() == "product"
            for value in item_type
        ):
            return item

    return {}


def extract_jsonld_brand(product):
    brand = product.get("brand")

    if isinstance(brand, dict):
        return clean_text(brand.get("name"))

    if isinstance(brand, str):
        return clean_text(brand)

    return None


def extract_category_context(soup, product):
    """Collect category hints from Product JSON-LD and breadcrumb markup."""
    parts = []
    category_value = product.get("category")
    if isinstance(category_value, list):
        parts.extend(str(value) for value in category_value)
    elif isinstance(category_value, dict):
        parts.extend(str(value) for value in category_value.values())
    elif category_value:
        parts.append(str(category_value))

    for selector in (
        '[aria-label="breadcrumb"]',
        "nav.breadcrumb",
        ".breadcrumb",
        '[itemtype*="BreadcrumbList"]'
    ):
        element = soup.select_one(selector)
        if element:
            parts.append(element.get_text(" ", strip=True))

    for item in collect_jsonld_objects(soup):
        item_type = item.get("@type", [])
        if isinstance(item_type, str):
            item_type = [item_type]
        if "BreadcrumbList" in item_type:
            for entry in item.get("itemListElement", []):
                if isinstance(entry, dict):
                    label = entry.get("name")
                    if label:
                        parts.append(str(label))
    return clean_text(" ".join(parts)) or ""


def extract_jsonld_offer(product):
    """
    Extract price and availability from Product offers.
    """
    offers = product.get("offers")

    if isinstance(offers, list):
        offers = offers[0] if offers else {}

    if not isinstance(offers, dict):
        offers = {}

    sale_price = parse_price(offers.get("price"))

    if sale_price is None:
        sale_price = parse_price(
            offers.get("lowPrice")
        )

    availability = str(
        offers.get("availability", "")
    ).lower()

    if "preorder" in availability or "pre-order" in availability:
        stock_status = "pre_order"

    elif "instock" in availability:
        stock_status = "in_stock"

    elif (
        "outofstock" in availability
        or "soldout" in availability
    ):
        stock_status = "out_of_stock"

    else:
        stock_status = "unknown"

    return sale_price, stock_status


# ============================================================
# 5. PRODUCT LISTING EXTRACTION
# ============================================================

def extract_product_links(soup, category=None):
    """
    Extract product URLs from listing pages.

    Uses known CellphoneS selectors first, then fallback
    selectors and JSON-LD ItemList.
    """
    links = set()

    selectors = [
        "div.product-info-container.product-item a.product__link",
        "div.product-item a.product__link",
        "a.product__link",
        "div.product-info a",
        "a[href$='.html']"
    ]

    for selector in selectors:
        for element in soup.select(selector):
            href = element.get("href")
            url = normalize_url(href)

            if url and (category is None or is_product_url_for_category(url, category)):
                links.add(url)

    # Also inspect JSON-LD ItemList entries.
    objects = collect_jsonld_objects(soup)

    for item in objects:
        item_type = item.get("@type", [])

        if isinstance(item_type, str):
            item_type = [item_type]

        if "ItemList" not in item_type:
            continue

        entries = item.get("itemListElement", [])

        for entry in entries:
            if not isinstance(entry, dict):
                continue

            item_data = entry.get("item", entry)

            if isinstance(item_data, dict):
                url = normalize_url(
                    item_data.get("url")
                )

                if url and (category is None or is_product_url_for_category(url, category)):
                    links.add(url)

            elif isinstance(item_data, str):
                url = normalize_url(item_data)

                if url and (category is None or is_product_url_for_category(url, category)):
                    links.add(url)

    return sorted(links)


def is_product_url_for_category(url, category):
    """Use category-specific URL patterns to discard unrelated navigation."""
    path = urlparse(url or "").path.casefold().strip("/")
    # CellphoneS product URLs are single-segment root slugs (<slug>.html);
    # nested paths like /phu-kien/... or /thiet-bi-am-thanh/... are category pages.
    if not path or "/" in path:
        return False
    slug = unquote(path)
    if not slug.endswith(".html"):
        return False
    if slug in {"tai-nghe-khong-day.html", "pin-du-phong.html", "chuot-khong-day.html", "ban-phim.html", "loa-bluetooth.html"}:
        return False
    if category == "Tai nghe không dây":
        return any(key in slug for key in (
            "tai-nghe", "airpods", "galaxy-buds", "redmi-buds", "freebuds"
        ))
    if category == "Sạc dự phòng":
        return any(key in slug for key in (
            "pin-du-phong", "sac-pin-du-phong", "sac-du-phong"
        ))
    if category == "Chuột không dây":
        return any(key in slug for key in ("chuot", "mouse"))
    if category == "Bàn phím cơ / Bàn phím không dây":
        return any(key in slug for key in ("ban-phim", "keyboard"))
    if category == "Loa Bluetooth mini":
        return any(key in slug for key in ("loa", "speaker"))
    return False


def limit_reached(count, limit):
    return limit is not None and count >= limit


# ------------------------------------------------------------
# 5a. Browser listing: keep clicking "Xem thêm" until exhausted
# ------------------------------------------------------------

# Runs inside the page. It finds the visible "Xem thêm" control that loads
# more products and tags it with data-crawler-load-more="1" so Python can
# click it through a stable locator.
#
# Why this is more robust than get_by_text("Xem thêm", exact=True):
#   * the label is Unicode-normalised (NFC) before comparing, so a decomposed
#     "ê"/"ế" never makes the match silently fail;
#   * it also accepts "Xem thêm 20 sản phẩm" / "Xem thêm (20)" variants;
#   * it skips the SEO text, article, comment and footer "Xem thêm" expanders;
#   * it picks the innermost matching element (the real label), in DOM order,
#     so the product-list button always wins over expanders placed below it.
MARK_LOAD_MORE_JS = r"""
() => {
  const norm = (t) => (t || '').normalize('NFC').replace(/\s+/g, ' ').trim().toLowerCase();
  const label = /^xem thêm(?: \(?[\d.,]+\)?(?: sản phẩm)?)?$/;
  const excluded = 'footer, article, [class*="comment"], [id*="comment"], [class*="seo"]';
  const visible = (el) => {
    const rect = el.getBoundingClientRect();
    const style = window.getComputedStyle(el);
    return rect.width > 0 && rect.height > 0 &&
           style.visibility !== 'hidden' && style.display !== 'none';
  };

  document.querySelectorAll('[data-crawler-load-more]')
          .forEach((el) => el.removeAttribute('data-crawler-load-more'));

  const matches = Array.from(document.querySelectorAll('button, a, div, span, p'))
    .filter((el) => el.childElementCount <= 4 &&
                    label.test(norm(el.textContent)) &&
                    visible(el) &&
                    !el.closest(excluded));

  // Keep only the innermost element of any nested matches.
  const innermost = matches.filter(
    (el) => !matches.some((other) => other !== el && el.contains(other))
  );
  if (!innermost.length) return false;

  innermost[0].setAttribute('data-crawler-load-more', '1');
  return true;
}
"""

LOAD_MORE_LOCATOR = '[data-crawler-load-more="1"]'


def new_listing_page(browser):
    """Open a page that looks like a normal Vietnamese desktop Chrome."""
    page = browser.new_page(
        user_agent=HEADERS["User-Agent"],
        locale="vi-VN",
        viewport={"width": 1440, "height": 900},
    )
    # Skip heavy media/fonts to speed up listing rendering without affecting DOM/JS.
    page.route(
        "**/*",
        lambda route: route.abort()
        if route.request.resource_type in ("image", "media", "font")
        else route.continue_(),
    )
    return page


def get_listing_product_urls(page, category):
    """Return every product URL currently present in the DOM (DOM order)."""
    product_selectors = (
        "div.product-info-container.product-item a.product__link, "
        "div.product-item a.product__link, "
        "a.product__link, "
        "div.product-info a"
    )
    hrefs = page.locator(product_selectors).evaluate_all(
        "els => els.map(a => a.href).filter(Boolean)"
    )
    if not hrefs:
        hrefs = page.locator("a[href]").evaluate_all(
            "els => els.map(a => a.href).filter(Boolean)"
        )
    urls = []
    seen = set()
    for href in hrefs:
        url = normalize_url(href)
        if url and url not in seen and is_product_url_for_category(url, category):
            seen.add(url)
            urls.append(url)
    return urls


def wait_for_listing_products(page, category, timeout_ms=20000):
    """Wait until the first batch of product links has been rendered."""
    deadline = time.monotonic() + timeout_ms / 1000
    urls = []
    while time.monotonic() < deadline:
        urls = get_listing_product_urls(page, category)
        if urls:
            page.wait_for_timeout(800)  # let the first batch finish rendering
            return get_listing_product_urls(page, category)
        page.wait_for_timeout(500)
    return urls


def wait_for_more_products(page, category, previous_count,
                           timeout_ms=LOAD_MORE_GROWTH_TIMEOUT_MS):
    """
    After a click, poll until the number of product links grows.
    Returns the latest URL list (unchanged if nothing new appeared in time).
    """
    deadline = time.monotonic() + timeout_ms / 1000
    urls = get_listing_product_urls(page, category)
    while time.monotonic() < deadline:
        if len(urls) > previous_count:
            page.wait_for_timeout(700)  # the rest of the batch may still be rendering
            return get_listing_product_urls(page, category)
        page.wait_for_timeout(500)
        urls = get_listing_product_urls(page, category)
    return urls


def click_load_more(page, prefer_js=False):
    """
    Find and click the product-list "Xem thêm" control.

    A normal mouse click is tried first. If something covers the button
    (popup, floating "Lên đầu" / "Liên hệ" widgets, cookie banner...), the
    mouse would hit the cover instead of the button, so we fall back to a
    JavaScript click, which is not affected by overlays.

    Returns "native" or "js" for the method used, or None if no button exists.
    """
    try:
        if not page.evaluate(MARK_LOAD_MORE_JS):
            return None
    except Exception as error:
        logger.debug("Load-more lookup failed: %s", error)
        return None

    target = page.locator(LOAD_MORE_LOCATOR).first

    if not prefer_js:
        try:
            target.scroll_into_view_if_needed(timeout=3000)
            page.wait_for_timeout(300)
            target.click(timeout=3000)
            return "native"
        except Exception as error:
            logger.debug("Native click blocked (%s); switching to JavaScript click.", error)

    try:
        target.evaluate("el => el.click()")
        return "js"
    except Exception as error:
        logger.debug("JavaScript click on load-more failed: %s", error)

    return None


def load_all_listing_products(page, category, limit, delay):
    """
    Keep pressing "Xem thêm" until every product of the listing is in the DOM.

    Stops when:
      * the button is gone (checked several times, because it can briefly
        disappear while a batch is loading),
      * several consecutive clicks add no new product,
      * the optional per-category limit is reached, or
      * MAX_LOAD_MORE_CLICKS is hit (safety cap).

    Returns (product_urls, click_count).
    """
    urls = wait_for_listing_products(page, category)
    logger.info("Initial products rendered: %s", len(urls))

    clicks = 0
    no_growth = 0
    no_button = 0
    prefer_js = False

    while not limit_reached(len(urls), limit) and clicks < MAX_LOAD_MORE_CLICKS:
        method = click_load_more(page, prefer_js=prefer_js)
        if method is None:
            no_button += 1
            if no_button >= MAX_NO_BUTTON_CHECKS:
                logger.info(
                    "No more 'Xem thêm' button - listing fully loaded (%s products, %s clicks).",
                    len(urls), clicks
                )
                break
            page.wait_for_timeout(1500)
            urls = get_listing_product_urls(page, category)
            continue

        no_button = 0
        clicks += 1
        if method == "js":
            prefer_js = True  # native clicks are being blocked; stay on JS for this page
        previous = len(urls)
        urls = wait_for_more_products(page, category, previous)

        if len(urls) > previous:
            no_growth = 0
            logger.info(
                "Click #%s on 'Xem thêm': %s -> %s products",
                clicks, previous, len(urls)
            )
        else:
            no_growth += 1
            prefer_js = True  # the mouse click may have been swallowed; retry via JS
            logger.warning(
                "Click #%s added no products (%s/%s).",
                clicks, no_growth, MAX_NO_GROWTH_CLICKS
            )
            if no_growth >= MAX_NO_GROWTH_CLICKS:
                logger.info("Stopping: repeated clicks no longer load products.")
                break

        page.wait_for_timeout(int(delay * 1000))

    return urls, clicks


def crawl_category_with_browser(browser, category_url, category, limit, delay, debug_dir):
    """Render a JS listing, press 'Xem thêm' until exhausted, collect product links."""
    page = new_listing_page(browser)
    found = []
    visited_pages = set()
    current_url = category_url
    try:
        while current_url and current_url not in visited_pages and not limit_reached(len(found), limit):
            visited_pages.add(current_url)
            logger.info("Rendering listing page: %s", current_url)
            response = page.goto(current_url, wait_until="domcontentloaded", timeout=60000)
            if response and response.status >= 400:
                logger.warning("Browser listing response HTTP %s: %s", response.status, current_url)
                break
            try:
                page.locator("div.product-item a.product__link, a.product__link").first.wait_for(
                    state="attached", timeout=10000
                )
            except Exception:
                pass
            page.wait_for_timeout(400)
            page.evaluate("window.scrollTo(0, document.body.scrollHeight)")
            page.wait_for_timeout(400)

            page_urls, clicks = load_all_listing_products(page, category, limit, delay)

            if clicks == 0:
                logger.warning(
                    "'Xem thêm' was never clicked on %s (found %s products). "
                    "Saving a screenshot to debug the page.",
                    current_url, len(page_urls)
                )
                try:
                    debug_dir.mkdir(parents=True, exist_ok=True)
                    page.screenshot(path=str(debug_dir / "listing_no_load_more.png"))
                except Exception as error:
                    logger.debug("Screenshot failed: %s", error)

            for url in page_urls:
                if url not in found:
                    found.append(url)

            logger.info(
                "Listing done: %s unique product URLs after %s load-more clicks.",
                len(found), clicks
            )

            save_debug_response(debug_dir, current_url, page.content())
            next_url = None
            for selector in ('a[rel="next"]', ".pagination a.next", ".pagination__next a", "a.next"):
                locator = page.locator(selector).first
                try:
                    if locator.count() and locator.get_attribute("href"):
                        next_url = normalize_url(urljoin(current_url, locator.get_attribute("href")))
                        break
                except Exception:
                    continue
            current_url = next_url
            if current_url and current_url not in visited_pages:
                time.sleep(delay)
    finally:
        page.close()
    return (found[:limit] if limit is not None else found), len(visited_pages)


def extract_listing_title(soup):
    """Extract product title from a listing card."""
    return get_first_text(
        soup,
        [
            "div.product__name",
            ".product-name",
            ".product__title",
            "h3",
            "h2"
        ]
    )


def get_next_page_url(soup, current_url):
    """Find a conventional next-page link, if present."""
    selectors = [
        'a[rel="next"]',
        ".pagination a.next",
        ".pagination__next a",
        "a.next"
    ]

    for selector in selectors:
        element = soup.select_one(selector)

        if element and element.get("href"):
            return normalize_url(
                urljoin(current_url, element["href"])
            )

    return None


def crawl_category_listing(
    client,
    category_url,
    category,
    limit,
    delay,
    debug_dir
):
    """
    Collect product URLs from a category page.

    Follows ordinary HTML pagination when available.
    Does not click JavaScript-only 'show more' buttons.
    """
    product_urls = []
    visited_pages = set()

    current_url = category_url

    while current_url and not limit_reached(len(product_urls), limit):
        if current_url in visited_pages:
            break

        visited_pages.add(current_url)

        logger.info("Reading listing page: %s", current_url)

        html = fetch_html(client, current_url, debug_dir=debug_dir)

        if not html:
            break

        soup = BeautifulSoup(html, "lxml")

        page_links = extract_product_links(soup, category=category)

        if not page_links:
            logger.warning(
                "No product links found on listing page: %s",
                current_url
            )

        for url in page_links:
            if url not in product_urls:
                product_urls.append(url)

            if limit_reached(len(product_urls), limit):
                break

        next_url = get_next_page_url(
            soup,
            current_url
        )

        if not next_url or next_url in visited_pages:
            break

        current_url = next_url
        time.sleep(delay)

    return (product_urls[:limit] if limit is not None else product_urls), len(visited_pages)


# ============================================================
# 6. PRODUCT DETAIL EXTRACTION
# ============================================================

def extract_product_name(soup, product):
    name = clean_text(product.get("name"))

    if name:
        return name

    return get_first_text(
        soup,
        [
            "h1",
            ".product__title",
            ".product-name",
            ".product__name"
        ]
    )


def extract_brand(soup, product):
    brand = extract_jsonld_brand(product)

    if brand:
        return brand

    return get_first_text(
        soup,
        [
            ".product__brand",
            ".product-brand",
            "[itemprop='brand']",
            ".brand-name"
        ]
    )


def extract_prices(soup, product):
    """
    Extract sale price and listed price.

    JSON-LD is preferred for the current price.
    HTML selectors are fallback sources.
    """
    sale_price, _ = extract_jsonld_offer(product)

    if sale_price is None:
        sale_price = parse_price(
            get_first_text(
                soup,
                [
                    ".product__price--show",
                    ".product-price",
                    ".price",
                    "[itemprop='price']"
                ]
            )
        )

    listed_price = parse_price(
        get_first_text(
            soup,
            [
                ".product__price--through",
                ".product__price--old",
                ".product-price-old",
                ".price-old",
                ".price-original"
            ]
        )
    )

    # Do not invent an original price when it is absent.
    return sale_price, listed_price


def extract_promo_label(soup):
    candidates = [
        ".coupon",
        ".product-promotion",
        ".promotion",
        ".product__price--percent",
        ".product__price--discount",
        ".discount-label"
    ]

    for selector in candidates:
        element = soup.select_one(selector)

        if element:
            text = clean_text(
                element.get_text(" ", strip=True)
            )

            if text:
                return text

    # Fallback: look for visible promotion-related text.
    page_text = clean_text(
        soup.get_text(" ", strip=True)
    ) or ""

    match = re.search(
        r"(giảm\s*\d+\s*%|tiết kiệm\s*[\d.,]+\s*(?:đ|₫)|"
        r"ưu đãi[^.]{0,100})",
        page_text,
        flags=re.IGNORECASE
    )

    return clean_text(match.group(0)) if match else None


def extract_stock_status(soup, product):
    _, jsonld_status = extract_jsonld_offer(
        product
    )

    if jsonld_status != "unknown":
        return jsonld_status

    page_text = (
        soup.get_text(" ", strip=True).lower()
    )

    out_of_stock_terms = [
        "hết hàng",
        "tạm hết hàng",
        "ngừng kinh doanh",
        "sản phẩm không có sẵn"
    ]

    in_stock_terms = [
        "thêm vào giỏ hàng",
        "mua ngay",
        "còn hàng"
    ]

    if any(term in page_text for term in out_of_stock_terms):
        return "out_of_stock"

    if any(term in page_text for term in ("đặt trước", "pre-order", "preorder")):
        return "pre_order"

    if any(term in page_text for term in in_stock_terms):
        return "in_stock"

    return "unknown"


def extract_original_retail_sku(soup, product, product_url):
    """Extract CellphoneS's numeric product_id/SKU, or an 8-digit deterministic hash."""
    slug = extract_slug(product_url)
    for key in ("sku", "mpn", "productID"):
        candidate = clean_text((product or {}).get(key))
        if candidate and candidate.isdigit():
            return candidate

    raw_html = str(soup)
    # CellphoneS Next.js payload stores the real numeric product_id even when
    # JSON-LD "sku" is a full or truncated URL slug.
    for pattern in (
        r'\\?"general\\?"\s*:\s*\{\s*\\?"product_id\\?"\s*:\s*(\d+)',
        r'\\?"product_id\\?"\s*:\s*(\d+)',
    ):
        match = re.search(pattern, raw_html)
        if match:
            return match.group(1)

    seed = normalize_url(product_url) or product_url or slug
    digest = hashlib.sha1(seed.encode("utf-8")).hexdigest()
    return f"{int(digest, 16) % 100_000_000:08d}"


def extract_retail_sku(soup, product, product_url):
    """Normalize CellphoneS SKU and prepend the CPS source prefix."""
    original_sku = extract_original_retail_sku(soup, product, product_url)
    if not original_sku:
        return None

    original_sku = str(original_sku).strip()
    if not original_sku:
        return None

    if original_sku.upper().startswith("CPS"):
        return original_sku

    return f"CPS{original_sku}"


_NEEDS_BROWSER_FALLBACK = object()


def extract_one_product(
    client,
    product_url,
    category,
    browser=None,
    debug_dir=None,
    rejection_callback=None,
    defer_browser_fallback=False,
):
    """Extract one product detail page into the 11-field schema."""
    def reject(reason):
        logger.info("Rejected product (%s): %s", reason, product_url)
        if rejection_callback:
            rejection_callback(reason, product_url)
        return None

    html = fetch_html(client, product_url, debug_dir=debug_dir)

    if not html and browser is not None:
        page = browser.new_page()
        try:
            page.goto(product_url, wait_until="domcontentloaded", timeout=60000)
            try:
                page.wait_for_load_state("networkidle", timeout=12000)
            except Exception:
                pass
            html = page.content()
            if debug_dir:
                save_debug_response(debug_dir, product_url, html)
        finally:
            page.close()

    if not html:
        if defer_browser_fallback:
            return _NEEDS_BROWSER_FALLBACK
        return reject("detail_fetch_failed")

    soup = BeautifulSoup(html, "lxml")

    jsonld_objects = collect_jsonld_objects(soup)
    product = find_product_jsonld(jsonld_objects)

    if not product and browser is not None:
        page = browser.new_page()
        try:
            page.goto(product_url, wait_until="domcontentloaded", timeout=60000)
            try:
                page.wait_for_load_state("networkidle", timeout=12000)
            except Exception:
                pass
            html = page.content()
            if debug_dir:
                save_debug_response(debug_dir, product_url, html)
            soup = BeautifulSoup(html, "lxml")
            product = find_product_jsonld(collect_jsonld_objects(soup))
        finally:
            page.close()

    if not product:
        if defer_browser_fallback:
            return _NEEDS_BROWSER_FALLBACK
        return reject("missing_product_jsonld")

    product_name = extract_product_name(
        soup,
        product
    )

    if not product_name:
        return reject("missing_product_name")

    category_context = extract_category_context(soup, product)
    name_lc = product_name.casefold()
    context_lc = category_context.casefold()
    category_match = False
    excluded = False
    if category == "Tai nghe không dây":
        category_match = any(term in name_lc or term in context_lc for term in (
            "không dây", "bluetooth", "wireless", "true wireless", "airpods",
            "galaxy buds", "redmi buds", "freebuds"
        ))
        excluded = any(term in name_lc or term in urlparse(product_url).path.casefold() for term in (
            "tai nghe có dây", "co-day", "corded", "wired", "ốp", "op-lung", "bao-da", "case"
        ))
    elif category == "Sạc dự phòng":
        category_match = any(term in name_lc or term in context_lc for term in (
            "sạc dự phòng", "pin dự phòng"
        ))
    elif category == "Chuột không dây":
        has_mouse = any(term in name_lc or term in context_lc for term in ("chuột", "chuot", "mouse"))
        is_wireless = any(term in name_lc or term in context_lc for term in ("không dây", "wireless", "bluetooth"))
        category_match = has_mouse and is_wireless
        excluded = any(term in name_lc for term in ("chuột có dây", "chuot-co-day", "wired mouse"))
    elif category == "Bàn phím cơ / Bàn phím không dây":
        has_keyboard = any(term in name_lc or term in context_lc for term in ("bàn phím", "ban phim", "keyboard"))
        target_type = any(term in name_lc or term in context_lc for term in (
            "cơ", "co", "mechanical", "không dây", "wireless", "bluetooth"
        ))
        category_match = has_keyboard and target_type
        excluded = any(term in name_lc for term in ("bàn phím laptop", "ban phim laptop", "keycap"))
    elif category == "Loa Bluetooth mini":
        category_match = any(term in name_lc or term in context_lc for term in (
            "loa", "speaker", "bluetooth"
        ))
        excluded = not any(term in name_lc or term in context_lc for term in ("bluetooth", "không dây", "wireless"))
    if not is_product_url_for_category(product_url, category) or not category_match or excluded:
        return reject("category_mismatch")

    sale_price, listed_price = extract_prices(
        soup,
        product
    )
    if sale_price is None or sale_price <= 0:
        return reject("missing_or_invalid_sale_price")
    min_price, max_price = CATEGORY_PRICE_RANGES[category]
    if not min_price <= sale_price <= max_price:
        return reject("sale_price_outside_category_range")

    stock_status = extract_stock_status(soup, product)

    if stock_status == "unknown":
        return reject("missing_or_invalid_stock_status")

    # Convert string stock status to Boolean for RetailProduct schema.
    in_stock_status = stock_status == "in_stock"

    sku = extract_retail_sku(soup, product, product_url)

    record = {
        "retail_source": "cellphones",
        "retail_sku": sku,
        "product_name": product_name,
        "brand_name": extract_brand(soup, product),
        "category": CATEGORY_VALUES[category],
        "sale_price": sale_price,
        "listed_price": listed_price,
        "promo_label": extract_promo_label(soup),
        "in_stock_status": in_stock_status,
        "product_url": product_url,
        "crawl_date": get_crawl_date()
    }

    return record


# ============================================================
# 7. SCHEMA VALIDATION
# ============================================================

def validate_record(record):
    try:
        RetailProduct.model_validate(record)
    except (ValidationError, TypeError, ValueError):
        return False
    return True


# ============================================================
# 8. SAVE DATA
# ============================================================

def save_data(records, output_dir, output_format, partial=False):
    output_dir.mkdir(
        parents=True,
        exist_ok=True
    )

    if not records:
        logger.warning(
            "No valid records. No output file was created."
        )
        return

    df = pd.DataFrame(
        records,
        columns=OUTPUT_FIELDS
    )

    # Remove duplicate product URLs.
    df = df.drop_duplicates(
        subset=["product_url"],
        keep="last"
    )

    date_tag = get_crawl_date()
    suffix = "_partial" if partial else ""

    if output_format in ("csv", "both"):
        csv_path = (
            output_dir /
            f"cellphones_products_{date_tag}{suffix}.csv"
        )

        temp_path = csv_path.with_suffix(csv_path.suffix + ".tmp")
        df.to_csv(
            temp_path,
            index=False,
            encoding="utf-8-sig"
        )
        temp_path.replace(csv_path)

        logger.info("CSV saved: %s", csv_path)

    if output_format in ("parquet", "both"):
        parquet_path = (
            output_dir /
            f"cellphones_products_{date_tag}{suffix}.parquet"
        )

        temp_path = parquet_path.with_suffix(parquet_path.suffix + ".tmp")
        df.to_parquet(
            temp_path,
            index=False,
            engine="pyarrow",
            compression="snappy"
        )
        temp_path.replace(parquet_path)

        logger.info("Parquet saved: %s", parquet_path)

    logger.info("Total valid products: %s", len(df))


# ============================================================
# 9. MAIN PIPELINE
# ============================================================

def run_extractor(
    limit_per_category=None,
    delay=1.5,
    output_dir=DEFAULT_OUTPUT_DIR,
    output_format="both",
    min_products_per_category=MIN_PRODUCTS_PER_CATEGORY,
    debug_dir=DEFAULT_DEBUG_DIR,
    allow_partial=False,
    max_workers=MAX_WORKERS,
):
    if max_workers < 1:
        raise ValueError("max_workers must be at least 1")

    all_records = []
    category_report = {}
    debug_dir.mkdir(parents=True, exist_ok=True)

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
        if sync_playwright is None:
            raise RuntimeError(
                "Playwright is not installed in this Python environment: "
                f"{sys.executable}. Run this script with the project .venv Python."
            )

        playwright_manager = sync_playwright()
        playwright = None
        browser = None
        try:
            configure_playwright_temp_dir()
            playwright = playwright_manager.start()
            browser = launch_browser(playwright)
        except Exception as error:
            if playwright:
                playwright.stop()
            raise RuntimeError(
                "Could not start Playwright with Chrome; refusing to run a partial "
                f"static crawl. Python: {sys.executable}. Cause: {error}"
            ) from error

        logger.info("JavaScript browser mode enabled (Playwright/Chrome).")

        for category, category_url in CATEGORY_URLS.items():
            logger.info("=" * 60)
            logger.info("Starting category: %s", category)

            pages_visited = 0
            if browser:
                product_urls, pages_visited = crawl_category_with_browser(
                    browser, category_url, category, limit_per_category, delay,
                    debug_dir / category_slug(category)
                )
            else:
                product_urls, pages_visited = crawl_category_listing(
                    client=client,
                    category_url=category_url,
                    category=category,
                    limit=limit_per_category,
                    delay=delay,
                    debug_dir=debug_dir / category_slug(category)
                )

            category_report[category] = {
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

            logger.info(
                "Found %s product URLs in %s",
                len(product_urls),
                category
            )

            cat_debug_dir = debug_dir / category_slug(category)
            results_by_url = {}
            deferred_urls = []
            rejection_lock = threading.Lock()

            def record_rejection(reason, url):
                with rejection_lock:
                    rejection_counts.update([reason])
                    rejected_products.append({"url": url, "reason": reason})

            worker_count = max(1, min(max_workers, len(product_urls))) if product_urls else 1
            with ThreadPoolExecutor(max_workers=worker_count) as executor:
                future_to_url = {
                    executor.submit(
                        extract_one_product,
                        client=client,
                        product_url=product_url,
                        category=category,
                        browser=None,
                        debug_dir=cat_debug_dir,
                        rejection_callback=record_rejection,
                        defer_browser_fallback=browser is not None,
                    ): product_url
                    for product_url in product_urls
                }
                for future in as_completed(future_to_url):
                    product_url = future_to_url[future]
                    try:
                        result = future.result()
                    except Exception as exc:
                        logger.warning("Worker error for %s: %s", product_url, exc)
                        record_rejection("worker_exception", product_url)
                        result = None
                    if result is _NEEDS_BROWSER_FALLBACK:
                        deferred_urls.append(product_url)
                    else:
                        results_by_url[product_url] = result

            if deferred_urls and browser is not None:
                logger.info(
                    "Running Playwright fallback for %s/%s products in %s",
                    len(deferred_urls),
                    len(product_urls),
                    category,
                )
                for product_url in deferred_urls:
                    results_by_url[product_url] = extract_one_product(
                        client=client,
                        product_url=product_url,
                        category=category,
                        browser=browser,
                        debug_dir=cat_debug_dir,
                        rejection_callback=record_rejection,
                        defer_browser_fallback=False,
                    )

            for index, product_url in enumerate(product_urls, start=1):
                logger.info(
                    "[%s/%s] Processed: %s",
                    index,
                    len(product_urls),
                    product_url,
                )
                record = results_by_url.get(product_url)
                if record and validate_record(record):
                    all_records.append(record)
                    category_report[category]["products_extracted"] += 1
                else:
                    category_report[category]["products_rejected_or_failed"] += 1
                    if record:
                        logger.warning("Record failed schema validation: %s", product_url)
                        record_rejection("schema_validation_failed", product_url)

            category_report[category]["rejection_reasons"] = dict(rejection_counts)
            category_report[category]["rejected_products"] = rejected_products

        if browser:
            browser.close()
            playwright.stop()

    report = {
        "crawl_date": get_crawl_date(),
        "mode": "playwright" if browser else "httpx_static",
        "limit_per_category": limit_per_category,
        "minimum_products_per_category": (
            min(min_products_per_category, limit_per_category)
            if limit_per_category is not None else min_products_per_category
        ),
        "categories": category_report,
        "total_valid_products": len(all_records),
        "output_written": False,
    }
    quality_path = output_dir / f"cellphones_quality_{get_crawl_date()}.json"
    output_dir.mkdir(parents=True, exist_ok=True)
    quality_minimum = (
        min(min_products_per_category, limit_per_category)
        if limit_per_category is not None else min_products_per_category
    )
    failures = [
        name for name, values in category_report.items()
        if values["products_extracted"] < quality_minimum
    ]
    if failures:
        report["quality_gate_failures"] = failures
        if allow_partial and all_records:
            save_data(
                records=all_records,
                output_dir=output_dir,
                output_format=output_format,
                partial=True,
            )
            report["output_written"] = True
        quality_path.write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
        logger.error(
            "Quality gate failed for %s. %s; see %s",
            ", ".join(failures),
            "Partial output saved" if report["output_written"] else "Product output was not changed",
            quality_path,
        )
        return False

    save_data(
        records=all_records,
        output_dir=output_dir,
        output_format=output_format
    )
    report["output_written"] = True
    quality_path.write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
    logger.info("Quality report saved: %s", quality_path)

    logger.info(
        "Extraction completed. Valid records: %s",
        len(all_records)
    )
    return True


def category_slug(category):
    return re.sub(r"[^a-z0-9]+", "_", category.casefold()).strip("_")


# ============================================================
# 10. COMMAND LINE
# ============================================================

def main():
    parser = argparse.ArgumentParser(
        description="CellphoneS retail product extractor"
    )

    parser.add_argument(
        "--limit-per-category",
        type=int,
        default=0,
        help="Maximum products per category; 0 means crawl until listing is exhausted."
    )

    parser.add_argument(
        "--delay",
        type=float,
        default=1.5,
        help="Delay between requests in seconds."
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
        default=DEFAULT_OUTPUT_DIR
    )

    parser.add_argument(
        "--format",
        choices=["csv", "parquet", "both"],
        default="both"
    )

    parser.add_argument(
        "--min-products-per-category",
        type=int,
        default=MIN_PRODUCTS_PER_CATEGORY,
        help="Minimum valid products required per category before outputs are updated."
    )

    parser.add_argument(
        "--debug-dir",
        type=Path,
        default=DEFAULT_DEBUG_DIR,
        help="Directory for raw listing and product HTML responses."
    )

    parser.add_argument(
        "--allow-partial",
        action="store_true",
        help="Write valid records to *_partial.csv/parquet even when the quality gate fails.",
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
        allow_partial=args.allow_partial,
        max_workers=args.workers,
    )
    if not success:
        raise SystemExit(2)


if __name__ == "__main__":
    main()
