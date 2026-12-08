"""Unit tests for the sequential Tiki bronze extractor using httpx.MockTransport."""

from __future__ import annotations

from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

import duckdb
import httpx
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from src.ingestion import tiki_extractor
from src.ingestion.schemas import ProductCategory
from src.ingestion.tiki_extractor import (
    CATEGORY_CONFIG,
    CATEGORY_PRICE_RANGES,
    TikiBlockedError,
    TikiExtractionError,
    TikiExtractor,
    default_crawl_date,
    extract_tiki,
    extract_tiki_reviews,
    main,
    parse_categories,
    parse_crawl_date,
)


def _listing_payload(
    ids: list[int],
    *,
    page: int = 1,
    last_page: int = 1,
) -> dict[str, Any]:
    return {
        "data": [{"id": pid, "name": f"Product {pid}"} for pid in ids],
        "paging": {"current_page": page, "last_page": last_page, "total": len(ids)},
    }


def _detail_payload(pid: int, **overrides: Any) -> dict[str, Any]:
    payload: dict[str, Any] = {
        "id": pid,
        "name": f"Tai nghe Test {pid}",
        "brand": {"id": 100, "name": "Sony"},
        "price": 1_290_000,
        "original_price": 1_590_000,
        "discount_rate": 19,
        "quantity_sold": {"text": "Đã bán 25", "value": 25},
        "rating_average": 4.7,
        "review_count": 12,
        "inventory_status": "available",
        "stock_item": {"qty": 50},
        "current_seller": {
            "id": 77142,
            "name": "ANKER STORE",
            "product_id": str(pid * 10 + 1),
        },
    }
    payload.update(overrides)
    return payload


def _review_payload(
    rid: int,
    pid: int,
    spid: int,
    *,
    seller: dict[str, Any] | None = None,
    content: str = "Pin trâu, giao hàng nhanh.",
    rating: int = 5,
    created_at: int = 1733385600,
) -> dict[str, Any]:
    return {
        "id": rid,
        "product_id": pid,
        "spid": spid,
        "seller": seller,
        "rating": rating,
        "content": content,
        "created_at": created_at,
        "created_by": {
            "id": 999001,
            "name": "Nguyễn Văn A",
            "full_name": "Nguyễn Văn A",
        },
        "customer_id": 999001,
    }


def test_category_config_covers_all_five_v3_categories() -> None:
    assert set(CATEGORY_CONFIG) == set(ProductCategory)
    category_ids = [cid for cid, _ in CATEGORY_CONFIG.values()]
    assert len(set(category_ids)) == len(ProductCategory)
    assert all(cid > 0 and url_key for cid, url_key in CATEGORY_CONFIG.values())


def test_default_crawl_date_respects_utc_plus_7_rollover() -> None:
    # 16:59 UTC == 23:59 UTC+7 (same day); 17:00 UTC == 00:00 UTC+7 (next day).
    before_midnight_vn = datetime(2026, 12, 5, 16, 59, tzinfo=UTC)
    after_midnight_vn = datetime(2026, 12, 5, 17, 0, tzinfo=UTC)
    assert default_crawl_date(before_midnight_vn) == date(2026, 12, 5)
    assert default_crawl_date(after_midnight_vn) == date(2026, 12, 6)
    assert parse_crawl_date("2026-12-05") == date(2026, 12, 5)
    with pytest.raises(ValueError):
        parse_crawl_date("20261205")
    with pytest.raises(ValueError):
        parse_crawl_date("2026-02-30")


def test_parse_categories_supports_subset_dedup_and_rejects_unknown() -> None:
    assert parse_categories(None) == list(ProductCategory)
    assert parse_categories(["POWER_BANK", "mechanical_keyboard,power_bank"]) == [
        ProductCategory.POWER_BANK,
        ProductCategory.MECHANICAL_KEYBOARD,
    ]
    with pytest.raises(ValueError):
        parse_categories(["smartwatch"])


def test_two_stage_skip_reviews_dedup_edge_cases_and_parquet_duckdb_roundtrip(
    tmp_path: Path,
) -> None:
    observed_headers: list[httpx.Headers] = []
    widget_calls: list[int] = []
    sleeps: list[float] = []

    details: dict[int, dict[str, Any]] = {
        # Category 1: valid with original_price=0 -> None and missing metrics -> None
        101: _detail_payload(
            101,
            original_price=0,
            discount_rate=None,
            quantity_sold={"text": "Chưa bán"},
            rating_average=None,
            review_count=None,
        ),
        # Category 1: out of stock -> skipped
        102: _detail_payload(102, inventory_status="out_of_stock"),
        # Category 1: stock_item.qty == 0 -> skipped
        103: _detail_payload(103, stock_item={"qty": 0}),
        # Category 1: missing current_seller -> skipped
        104: _detail_payload(104, current_seller=None),
        # Category 1: price <= 0 -> skipped
        105: _detail_payload(105, price=0),
        # Category 1: second valid item sharing seller 77142 to verify widget cache reuse
        106: _detail_payload(106, price=1_100_000, original_price=1_300_000),
        # Category 2: valid with non-official seller and genuine 0 metrics
        201: _detail_payload(
            201,
            brand=None,
            price=450_000,
            original_price=450_000,
            discount_rate=0,
            quantity_sold=0,
            rating_average=0,
            review_count=0,
            current_seller={"id": 15937, "name": "VINSEC", "product_id": "2019"},
        ),
    }

    def handler(request: httpx.Request) -> httpx.Response:
        observed_headers.append(request.headers)
        path = request.url.path
        if path == "/api/personalish/v1/blocks/listings":
            cat = request.url.params["category"]
            page = int(request.url.params["page"])
            if cat == "1811":
                if page == 1:
                    return httpx.Response(
                        200, json=_listing_payload([101, 102], page=1, last_page=2)
                    )
                return httpx.Response(
                    200, json=_listing_payload([103, 104, 105, 999, 106], page=2, last_page=2)
                )
            if cat == "1821":
                # Include duplicate product_id 101 from category 1 to verify global dedup.
                return httpx.Response(200, json=_listing_payload([101, 201], page=1, last_page=1))
        elif path.startswith("/api/v2/products/"):
            pid = int(path.rsplit("/", 1)[-1])
            if pid == 999:
                return httpx.Response(404)
            return httpx.Response(200, json=details[pid])
        elif path == "/shopping/v2/widgets/seller":
            sid = int(request.url.params["seller_id"])
            widget_calls.append(sid)
            if sid == 77142:
                return httpx.Response(
                    200, json={"data": {"seller": {"id": sid, "is_official": True}}}
                )
            return httpx.Response(404)
        elif path == "/api/v2/reviews":
            raise AssertionError("/api/v2/reviews must not be called when skip_reviews=True")
        return httpx.Response(404)

    result = extract_tiki(
        crawl_date=date(2026, 12, 5),
        categories=[ProductCategory.WIRELESS_EARBUDS, ProductCategory.POWER_BANK],
        skip_reviews=True,
        output_dir=tmp_path,
        transport=httpx.MockTransport(handler),
        sleep_fn=sleeps.append,
    )

    assert len(result.products) == 3
    assert [p.product_id for p in result.products] == [101, 106, 201]
    assert result.reviews == []
    assert result.reviews_path is None
    assert result.products_path == tmp_path / "crawl_date=2026-12-05" / "products.parquet"
    assert result.products_path.exists()
    assert not (result.products_path.parent / "reviews.parquet").exists()

    p101, p106, p201 = result.products
    assert p101.spid == 1011
    assert p101.is_official_store is True
    assert p106.is_official_store is True
    assert p101.original_price is None
    assert p101.discount_rate is None
    assert p101.quantity_sold is None
    assert p101.rating_average is None
    assert p101.review_count is None

    # Seller 15937 widget returned 404 -> preserves None without aborting batch.
    # Seller 77142 widget was called only once despite appearing on both 101 and 106.
    assert p201.brand_name is None
    assert p201.is_official_store is None
    assert p201.original_price == 450_000
    assert p201.discount_rate == 0.0
    assert p201.quantity_sold == 0
    assert p201.rating_average == 0.0
    assert p201.review_count == 0
    assert widget_calls == [77142, 15937]

    # Check Chrome-like headers and polite sleep ranges (1.5-2.5s per request, 5-8s between cats).
    assert observed_headers
    assert all("Chrome/" in h["user-agent"] for h in observed_headers)
    assert all(h["accept-language"].startswith("vi-VN") for h in observed_headers)
    assert all(h["referer"] == "https://tiki.vn/" for h in observed_headers)
    assert any(5.0 <= s <= 8.0 for s in sleeps)
    assert all((1.5 <= s <= 2.5) or (5.0 <= s <= 8.0) for s in sleeps)

    # Round-trip check with PyArrow and DuckDB types.
    table = pq.ParquetFile(result.products_path).read()
    assert table.num_rows == 3
    assert pa.types.is_int64(table.schema.field("original_price").type)
    assert pa.types.is_float64(table.schema.field("discount_rate").type)

    con = duckdb.connect(":memory:")
    col_types = {
        row[0]: row[1]
        for row in con.execute(
            f"DESCRIBE SELECT * FROM read_parquet('{result.products_path.as_posix()}')"
        ).fetchall()
    }
    assert col_types["product_id"] == "BIGINT"
    assert col_types["spid"] == "BIGINT"
    assert col_types["original_price"] == "BIGINT"
    assert col_types["quantity_sold"] == "BIGINT"
    assert col_types["review_count"] == "BIGINT"
    assert col_types["discount_rate"] == "DOUBLE"
    assert col_types["rating_average"] == "DOUBLE"
    assert col_types["is_official_store"] == "BOOLEAN"
    assert col_types["crawl_date"] == "DATE"

    row_101 = con.execute(
        "SELECT original_price, discount_rate, quantity_sold, rating_average, review_count "
        f"FROM read_parquet('{result.products_path.as_posix()}') WHERE product_id = 101"
    ).fetchone()
    assert row_101 == (None, None, None, None, None)
    official_rows = con.execute(
        "SELECT product_id, is_official_store "
        f"FROM read_parquet('{result.products_path.as_posix()}') ORDER BY product_id"
    ).fetchall()
    assert official_rows == [(101, True), (106, True), (201, None)]


def test_reviews_stage_dedups_handles_nullable_seller_strips_and_redacts_pii(
    tmp_path: Path,
) -> None:
    review_calls: list[dict[str, str]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path == "/api/personalish/v1/blocks/listings":
            return httpx.Response(200, json=_listing_payload([301], page=1, last_page=1))
        if path == "/api/v2/products/301":
            return httpx.Response(
                200,
                json=_detail_payload(
                    301,
                    review_count=3,
                    current_seller={
                        "id": 1,
                        "name": "Tiki Trading",
                        "product_id": "3011",
                        "is_official": True,
                    },
                ),
            )
        if path == "/api/v2/reviews":
            review_calls.append(dict(request.url.params))
            page = int(request.url.params["page"])
            if page == 1:
                return httpx.Response(
                    200,
                    json={
                        "data": [
                            _review_payload(
                                9001,
                                301,
                                3019,  # Tiki review spid may differ from queried spid
                                seller=None,
                                content="Liên hệ user@example.com hoặc 0912345678 nhé.",
                            ),
                            _review_payload(
                                9002,
                                301,
                                3011,
                                seller={"id": 1, "name": "Tiki Trading"},
                                content="",  # blank content -> skipped
                            ),
                        ],
                        "paging": {"current_page": 1, "last_page": 2},
                    },
                )
            return httpx.Response(
                200,
                json={
                    "data": [
                        # Duplicate review_id 9001 across pages -> deduped
                        _review_payload(9001, 301, 3019, seller=None, content="Trùng"),
                        _review_payload(
                            9003,
                            301,
                            3011,
                            seller={"id": 1},
                            content="Âm thanh ổn định.",
                        ),
                    ],
                    "paging": {"current_page": 2, "last_page": 2},
                },
            )
        return httpx.Response(404)

    result = extract_tiki(
        crawl_date=date(2026, 12, 5),
        categories=[ProductCategory.WIRELESS_EARBUDS],
        skip_reviews=False,
        output_dir=tmp_path,
        transport=httpx.MockTransport(handler),
        sleep_fn=lambda _: None,
    )

    assert len(review_calls) == 2
    assert review_calls[0]["product_id"] == "301"
    assert review_calls[0]["spid"] == "3011"
    assert len(result.reviews) == 2
    assert [r.review_id for r in result.reviews] == [9001, 9003]

    r1, r2 = result.reviews
    assert r1.seller_id is None
    assert r1.spid == 3019
    assert r1.review_content == "Liên hệ [REDACTED_EMAIL] hoặc [REDACTED_PHONE] nhé."
    assert r2.seller_id == 1

    assert result.reviews_path is not None
    assert result.reviews_path.exists()
    rev_table = pq.ParquetFile(result.reviews_path).read()
    assert "created_by" not in rev_table.column_names
    assert "customer_id" not in rev_table.column_names
    assert rev_table.num_rows == 2

    con = duckdb.connect(":memory:")
    rev_types = {
        row[0]: row[1]
        for row in con.execute(
            f"DESCRIBE SELECT * FROM read_parquet('{result.reviews_path.as_posix()}')"
        ).fetchall()
    }
    assert rev_types["review_id"] == "BIGINT"
    assert rev_types["seller_id"] == "BIGINT"
    assert rev_types["review_created_at"] == "TIMESTAMP WITH TIME ZONE"
    assert rev_types["crawl_date"] == "DATE"


def test_retries_429_retry_after_5xx_and_timeout(tmp_path: Path) -> None:
    attempts = {"listing": 0, "detail": 0}
    sleeps: list[float] = []

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path == "/api/personalish/v1/blocks/listings":
            attempts["listing"] += 1
            if attempts["listing"] == 1:
                return httpx.Response(429, headers={"Retry-After": "6"})
            if attempts["listing"] == 2:
                return httpx.Response(503)
            return httpx.Response(200, json=_listing_payload([401], page=1, last_page=1))
        if path == "/api/v2/products/401":
            attempts["detail"] += 1
            if attempts["detail"] == 1:
                raise httpx.ReadTimeout("timed out", request=request)
            return httpx.Response(
                200,
                json=_detail_payload(
                    401,
                    current_seller={
                        "id": 1,
                        "name": "Tiki Trading",
                        "product_id": "4011",
                        "is_official": True,
                    },
                ),
            )
        return httpx.Response(404)

    result = extract_tiki(
        crawl_date=date(2026, 12, 5),
        categories=[ProductCategory.MECHANICAL_KEYBOARD],
        skip_reviews=True,
        output_dir=tmp_path,
        transport=httpx.MockTransport(handler),
        sleep_fn=sleeps.append,
    )

    assert len(result.products) == 1
    assert attempts["listing"] == 3
    assert attempts["detail"] == 2
    assert 6.0 in sleeps
    assert any(s >= 2.0 for s in sleeps)
    assert tiki_extractor._parse_retry_after("not-a-date") is None
    http_date_sec = tiki_extractor._parse_retry_after(
        "Sat, 05 Dec 2026 12:00:10 GMT",
        now=datetime(2026, 12, 5, 12, 0, 0, tzinfo=UTC),
    )
    assert http_date_sec == 10.0


def test_aborts_early_on_consecutive_blocks_and_nonzero_on_zero_products(tmp_path: Path) -> None:
    calls = 0

    def blocked_handler(_request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        return httpx.Response(403, text="Forbidden")

    with TikiExtractor(
        transport=httpx.MockTransport(blocked_handler),
        sleep_fn=lambda _: None,
        max_consecutive_blocks=3,
    ) as extractor:
        with pytest.raises(TikiBlockedError):
            extractor.run(
                crawl_date=date(2026, 12, 5),
                categories=list(ProductCategory),
                skip_reviews=True,
                output_dir=tmp_path,
            )
    # Aborted at 3rd consecutive 403 instead of walking all 5 categories.
    assert calls == 3
    assert not (tmp_path / "crawl_date=2026-12-05" / "products.parquet").exists()

    # Zero valid products (e.g., all out of stock) must also raise TikiExtractionError.
    def all_oos_handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/api/personalish/v1/blocks/listings":
            return httpx.Response(200, json=_listing_payload([501], page=1, last_page=1))
        if request.url.path == "/api/v2/products/501":
            return httpx.Response(200, json=_detail_payload(501, inventory_status="out_of_stock"))
        return httpx.Response(404)

    with pytest.raises(TikiExtractionError):
        extract_tiki(
            crawl_date=date(2026, 12, 5),
            categories=[ProductCategory.POWER_BANK],
            skip_reviews=True,
            output_dir=tmp_path,
            transport=httpx.MockTransport(all_oos_handler),
            sleep_fn=lambda _: None,
        )
    assert not (tmp_path / "crawl_date=2026-12-05" / "products.parquet").exists()


def test_cli_main_arguments_and_exit_codes(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    captured: dict[str, Any] = {}

    def fake_extract_tiki(**kwargs: Any) -> tiki_extractor.ExtractionResult:
        captured.update(kwargs)
        out = tmp_path / "crawl_date=2026-12-05" / "products.parquet"
        out.parent.mkdir(parents=True, exist_ok=True)
        out.write_bytes(b"")
        return tiki_extractor.ExtractionResult(
            crawl_date=kwargs["crawl_date"],
            products=[],
            reviews=[],
            products_path=out,
            reviews_path=None,
        )

    monkeypatch.setattr(tiki_extractor, "extract_tiki", fake_extract_tiki)
    exit_code = main(
        [
            "--crawl-date",
            "2026-12-05",
            "--skip-reviews",
            "--categories",
            "mechanical_keyboard",
            "power_bank",
        ]
    )
    assert exit_code == 0
    assert captured["crawl_date"] == date(2026, 12, 5)
    assert captured["skip_reviews"] is True
    assert captured["categories"] == [
        ProductCategory.MECHANICAL_KEYBOARD,
        ProductCategory.POWER_BANK,
    ]

    # Extraction failure returns exit code 1.
    def failing_extract(**_kwargs: Any) -> tiki_extractor.ExtractionResult:
        raise TikiExtractionError("no products")

    monkeypatch.setattr(tiki_extractor, "extract_tiki", failing_extract)
    assert main(["--skip-reviews"]) == 1

    # Invalid CLI category/date exits non-zero via argparse.
    with pytest.raises(SystemExit) as exc_info:
        main(["--crawl-date", "20261205"])
    assert exc_info.value.code != 0

    with pytest.raises(SystemExit) as cat_exc:
        main(["--categories", "unknown_cat"])
    assert cat_exc.value.code != 0

    # Omitting --crawl-date defaults to today in UTC+7.
    captured.clear()
    monkeypatch.setattr(tiki_extractor, "extract_tiki", fake_extract_tiki)
    assert main(["--skip-reviews"]) == 0
    assert captured["crawl_date"] == default_crawl_date()
    assert captured["categories"] == list(ProductCategory)


def test_non_json_200_widget_malformed_data_and_decoding_error_handling(tmp_path: Path) -> None:
    # 1. HTML/non-dict 200 responses must not clear consecutive blocks and must abort early.
    detail_calls = 0

    def html_block_handler(request: httpx.Request) -> httpx.Response:
        nonlocal detail_calls
        if request.url.path == "/api/personalish/v1/blocks/listings":
            return httpx.Response(
                200, json=_listing_payload([6001, 6002, 6003, 6004], page=1, last_page=1)
            )
        detail_calls += 1
        if detail_calls == 1:
            return httpx.Response(403, text="blocked")
        if detail_calls == 2:
            return httpx.Response(200, text="<html>captcha</html>")
        return httpx.Response(200, json=["unexpected-list"])

    with TikiExtractor(
        transport=httpx.MockTransport(html_block_handler),
        sleep_fn=lambda _: None,
        max_consecutive_blocks=3,
    ) as extractor:
        with pytest.raises(TikiBlockedError):
            extractor.run(
                crawl_date=date(2026, 12, 5),
                categories=[ProductCategory.MECHANICAL_KEYBOARD],
                skip_reviews=True,
                output_dir=tmp_path,
            )
    assert detail_calls == 3

    # 2. Malformed widget data ([] instead of dict) and original_price < price do not crash batch.
    def edge_handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path == "/api/personalish/v1/blocks/listings":
            return httpx.Response(200, json=_listing_payload([601, 602], page=1, last_page=1))
        if path == "/api/v2/products/601":
            # original_price < price -> skipped via ValidationError without aborting batch.
            return httpx.Response(
                200, json=_detail_payload(601, price=900_000, original_price=500_000)
            )
        if path == "/api/v2/products/602":
            return httpx.Response(
                200,
                json=_detail_payload(
                    602,
                    brand={"id": 0, "name": None},
                    brand_name="Logitech",
                    current_seller={"id": 888, "name": "Tech Shop", "product_id": "6021"},
                ),
            )
        if path == "/shopping/v2/widgets/seller":
            return httpx.Response(200, json={"data": ["unexpected"]})
        return httpx.Response(404)

    res = extract_tiki(
        crawl_date=date(2026, 12, 5),
        categories=[ProductCategory.WIRELESS_MOUSE],
        skip_reviews=True,
        output_dir=tmp_path,
        transport=httpx.MockTransport(edge_handler),
        sleep_fn=lambda _: None,
    )
    assert [p.product_id for p in res.products] == [602]
    assert res.products[0].brand_name == "Logitech"
    assert res.products[0].is_official_store is None

    # 3. DecodingError retries and triggers TikiBlockedError once max_consecutive_blocks reached.
    decode_calls = 0

    def decode_err_handler(request: httpx.Request) -> httpx.Response:
        nonlocal decode_calls
        decode_calls += 1
        raise httpx.DecodingError("corrupt gzip", request=request)

    with TikiExtractor(
        transport=httpx.MockTransport(decode_err_handler),
        sleep_fn=lambda _: None,
        max_retries=1,
        max_consecutive_blocks=2,
    ) as extractor:
        with pytest.raises(TikiBlockedError):
            extractor.run(
                crawl_date=date(2026, 12, 5),
                categories=[ProductCategory.MECHANICAL_KEYBOARD, ProductCategory.POWER_BANK],
                skip_reviews=True,
                output_dir=tmp_path,
            )
    assert decode_calls == 4


def test_unvisited_candidates_and_canonical_redirect_dedup(tmp_path: Path) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path == "/api/personalish/v1/blocks/listings":
            cat = request.url.params["category"]
            if cat == "1811":
                # 801 fulfills target_per_category=1; 802 stays unvisited in category 1.
                return httpx.Response(200, json=_listing_payload([801, 802], page=1, last_page=1))
            if cat == "1821":
                # 802 must still be eligible for category 2; 803 redirects to canonical id 801.
                return httpx.Response(200, json=_listing_payload([802, 803], page=1, last_page=1))
        if path.startswith("/api/v2/products/"):
            pid = int(path.rsplit("/", 1)[-1])
            canonical_id = 801 if pid == 803 else pid
            return httpx.Response(
                200,
                json=_detail_payload(
                    canonical_id,
                    current_seller={
                        "id": 1,
                        "name": "Tiki Trading",
                        "product_id": str(canonical_id * 10),
                        "is_official": True,
                    },
                ),
            )
        return httpx.Response(404)

    res = extract_tiki(
        crawl_date=date(2026, 12, 5),
        categories=[ProductCategory.WIRELESS_EARBUDS, ProductCategory.POWER_BANK],
        skip_reviews=True,
        output_dir=tmp_path,
        transport=httpx.MockTransport(handler),
        sleep_fn=lambda _: None,
        target_per_category=1,
    )
    assert [(p.category, p.product_id) for p in res.products] == [
        (ProductCategory.WIRELESS_EARBUDS, 801),
        (ProductCategory.POWER_BANK, 802),
    ]


def test_reviews_skips_zero_review_count_and_respects_per_product_cap(tmp_path: Path) -> None:
    review_requests: list[tuple[str, str]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path == "/api/personalish/v1/blocks/listings":
            return httpx.Response(200, json=_listing_payload([901, 902], page=1, last_page=1))
        if path == "/api/v2/products/901":
            return httpx.Response(
                200,
                json=_detail_payload(
                    901,
                    review_count=0,
                    current_seller={
                        "id": 1,
                        "name": "Tiki Trading",
                        "product_id": "9011",
                        "is_official": True,
                    },
                ),
            )
        if path == "/api/v2/products/902":
            return httpx.Response(
                200,
                json=_detail_payload(
                    902,
                    review_count=10,
                    current_seller={
                        "id": 1,
                        "name": "Tiki Trading",
                        "product_id": "9021",
                        "is_official": True,
                    },
                ),
            )
        if path == "/api/v2/reviews":
            pid = request.url.params["product_id"]
            page = request.url.params["page"]
            review_requests.append((pid, page))
            base = (int(page) - 1) * 2
            return httpx.Response(
                200,
                json={
                    "data": [
                        _review_payload(9100 + base + 1, 902, 9021, seller={"id": 0}),
                        _review_payload(9100 + base + 2, 902, 9021, seller={"id": 1}),
                    ],
                    "paging": {"current_page": int(page), "last_page": 3},
                },
            )
        return httpx.Response(404)

    with TikiExtractor(
        transport=httpx.MockTransport(handler),
        sleep_fn=lambda _: None,
        max_reviews_per_product=3,
    ) as extractor:
        res = extractor.run(
            crawl_date=date(2026, 12, 5),
            categories=[ProductCategory.MECHANICAL_KEYBOARD],
            skip_reviews=False,
            output_dir=tmp_path,
        )

    # Product 901 had review_count=0 so /api/v2/reviews was never called for 901.
    assert review_requests == [("902", "1"), ("902", "2")]
    assert [r.review_id for r in res.reviews] == [9101, 9102, 9103]
    assert res.reviews[0].seller_id is None
    assert res.reviews[1].seller_id == 1


def test_all_null_optional_columns_preserve_duckdb_types_across_partitions(
    tmp_path: Path,
) -> None:
    def make_handler(all_null: bool):
        def handler(request: httpx.Request) -> httpx.Response:
            if request.url.path == "/api/personalish/v1/blocks/listings":
                pid = 701 if all_null else 702
                return httpx.Response(200, json=_listing_payload([pid], page=1, last_page=1))
            if request.url.path.startswith("/api/v2/products/"):
                pid = int(request.url.path.rsplit("/", 1)[-1])
                overrides: dict[str, Any] = {
                    "current_seller": {
                        "id": 1,
                        "name": "Tiki Trading",
                        "product_id": str(pid * 10),
                        "is_official": True,
                    }
                }
                if all_null:
                    overrides.update(
                        original_price=0,
                        discount_rate=None,
                        quantity_sold=None,
                        rating_average=None,
                        review_count=None,
                        brand=None,
                    )
                return httpx.Response(200, json=_detail_payload(pid, **overrides))
            return httpx.Response(404)

        return handler

    res_null = extract_tiki(
        crawl_date=date(2026, 12, 5),
        categories=[ProductCategory.MINI_BLUETOOTH_SPEAKER],
        skip_reviews=True,
        output_dir=tmp_path,
        transport=httpx.MockTransport(make_handler(True)),
        sleep_fn=lambda _: None,
    )
    res_full = extract_tiki(
        crawl_date=date(2026, 12, 6),
        categories=[ProductCategory.MINI_BLUETOOTH_SPEAKER],
        skip_reviews=True,
        output_dir=tmp_path,
        transport=httpx.MockTransport(make_handler(False)),
        sleep_fn=lambda _: None,
    )

    glob_pattern = f"{tmp_path.as_posix()}/crawl_date=*/products.parquet"
    con = duckdb.connect(":memory:")
    col_types = {
        row[0]: row[1]
        for row in con.execute(f"DESCRIBE SELECT * FROM read_parquet('{glob_pattern}')").fetchall()
    }
    assert col_types["original_price"] == "BIGINT"
    assert col_types["quantity_sold"] == "BIGINT"
    assert col_types["review_count"] == "BIGINT"
    assert col_types["discount_rate"] == "DOUBLE"
    assert col_types["rating_average"] == "DOUBLE"
    assert con.execute(f"SELECT COUNT(*) FROM read_parquet('{glob_pattern}')").fetchone()[0] == 2
    assert res_null.products_path.exists() and res_full.products_path.exists()


def test_price_range_and_excluded_name_filtering_in_stage1_and_stage2(tmp_path: Path) -> None:
    detail_calls: list[int] = []
    widget_calls: list[int] = []

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path == "/api/personalish/v1/blocks/listings":
            cat = request.url.params["category"]
            if cat == str(CATEGORY_CONFIG[ProductCategory.POWER_BANK][0]):
                return httpx.Response(
                    200,
                    json={
                        "data": [
                            {"id": 1001, "name": "Sạc dự phòng 100k", "price": 150_000},
                            {"id": 1002, "name": "Sạc dự phòng 3.5M", "price": 3_500_000},
                            {"id": 1003, "name": "Loa Soundbar mini", "price": 500_000},
                            # No listing price -> must reach Stage 2
                            {"id": 1004, "name": "Sạc dự phòng Anker 10000mAh"},
                        ],
                        "paging": {"current_page": 1, "last_page": 1},
                    },
                )
            if cat == str(CATEGORY_CONFIG[ProductCategory.MECHANICAL_KEYBOARD][0]):
                return httpx.Response(
                    200,
                    json={
                        "data": [
                            # Omitted listing price so Stage 2 enforces >= 350k and excludes giả cơ
                            {"id": 2001, "name": "Bàn phím cơ giá rẻ"},
                            {"id": 2002, "name": "Bàn phím gaming K82"},
                            {"id": 2003, "name": "Bàn phím cơ Keychron K2"},
                        ],
                        "paging": {"current_page": 1, "last_page": 1},
                    },
                )
            if cat == str(CATEGORY_CONFIG[ProductCategory.MINI_BLUETOOTH_SPEAKER][0]):
                return httpx.Response(
                    200,
                    json={
                        "data": [
                            {"id": 3001, "name": "Loa mini dưới ngưỡng"},
                            {"id": 3002, "name": "Loa JBL Go 4"},
                        ],
                        "paging": {"current_page": 1, "last_page": 1},
                    },
                )
        if path.startswith("/api/v2/products/"):
            pid = int(path.rsplit("/", 1)[-1])
            detail_calls.append(pid)
            overrides_map: dict[int, dict[str, Any]] = {
                1004: {"name": "Pin sạc dự phòng Anker", "price": 690_000},
                2001: {"name": "Bàn phím cơ mini", "price": 300_000},  # < 350k
                2002: {"name": "Bàn phím giả cơ LED RGB", "price": 450_000},
                2003: {
                    "name": "Bàn phím cơ Keychron K2",
                    "price": 1_890_000,
                    "original_price": 2_190_000,
                },
                3001: {"name": "Loa Bluetooth mini", "price": 250_000},  # < 300k
                3002: {"name": "Loa Bluetooth JBL Go 4", "price": 990_000},
            }
            payload = _detail_payload(
                pid,
                current_seller={"id": 5000 + pid, "name": "Official", "product_id": str(pid * 10)},
                **overrides_map[pid],
            )
            return httpx.Response(200, json=payload)
        if path == "/shopping/v2/widgets/seller":
            widget_calls.append(int(request.url.params["seller_id"]))
            return httpx.Response(
                200, json={"data": {"seller": {"id": widget_calls[-1], "is_official": True}}}
            )
        return httpx.Response(404)

    res = extract_tiki(
        crawl_date=date(2026, 12, 8),
        categories=[
            ProductCategory.POWER_BANK,
            ProductCategory.MECHANICAL_KEYBOARD,
            ProductCategory.MINI_BLUETOOTH_SPEAKER,
        ],
        skip_reviews=True,
        output_dir=tmp_path,
        transport=httpx.MockTransport(handler),
        sleep_fn=lambda _: None,
    )

    assert CATEGORY_PRICE_RANGES[ProductCategory.POWER_BANK] == (200_000, 3_000_000)
    assert [p.product_id for p in res.products] == [1004, 2003, 3002]
    # Stage 1 filtered 1001, 1002, 1003 before detail calls; Stage 2 filtered 2001, 2002, 3001
    # before calling widgets/seller.
    assert set(detail_calls) == {1004, 2001, 2002, 2003, 3001, 3002}
    assert widget_calls == [6004, 7003, 8002]


def test_per_category_incremental_save_and_resume_after_block(tmp_path: Path) -> None:
    listing_calls: list[str] = []
    block_power_bank = True

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path == "/api/personalish/v1/blocks/listings":
            cat = request.url.params["category"]
            listing_calls.append(cat)
            if cat == str(CATEGORY_CONFIG[ProductCategory.WIRELESS_EARBUDS][0]):
                return httpx.Response(200, json=_listing_payload([1101], page=1, last_page=1))
            if cat == str(CATEGORY_CONFIG[ProductCategory.POWER_BANK][0]):
                pids = [1201, 1202, 1203] if block_power_bank else [1201]
                return httpx.Response(200, json=_listing_payload(pids, page=1, last_page=1))
        if path.startswith("/api/v2/products/"):
            pid = int(path.rsplit("/", 1)[-1])
            if pid >= 1200 and block_power_bank:
                return httpx.Response(403, text="Forbidden")
            return httpx.Response(
                200,
                json=_detail_payload(
                    pid,
                    current_seller={
                        "id": 1,
                        "name": "Tiki Trading",
                        "product_id": str(pid * 10),
                        "is_official": True,
                    },
                ),
            )
        return httpx.Response(404)

    with TikiExtractor(
        transport=httpx.MockTransport(handler),
        sleep_fn=lambda _: None,
        target_per_category=1,
        max_consecutive_blocks=3,
    ) as extractor:
        with pytest.raises(TikiBlockedError):
            extractor.run(
                crawl_date=date(2026, 12, 8),
                categories=[ProductCategory.WIRELESS_EARBUDS, ProductCategory.POWER_BANK],
                skip_reviews=True,
                output_dir=tmp_path,
            )

    products_file = tmp_path / "crawl_date=2026-12-08" / "products.parquet"
    assert products_file.exists()
    assert pq.ParquetFile(products_file).read().num_rows == 1

    # Resume with power_bank unblocked: wireless_earbuds must not be re-fetched.
    block_power_bank = False
    listing_calls.clear()
    resumed = extract_tiki(
        crawl_date=date(2026, 12, 8),
        categories=[ProductCategory.WIRELESS_EARBUDS, ProductCategory.POWER_BANK],
        skip_reviews=True,
        output_dir=tmp_path,
        transport=httpx.MockTransport(handler),
        sleep_fn=lambda _: None,
        target_per_category=1,
        resume=True,
    )
    assert listing_calls == [str(CATEGORY_CONFIG[ProductCategory.POWER_BANK][0])]
    assert [p.product_id for p in resumed.products] == [1101, 1201]


def test_reviews_only_skips_stage1_stage2_prioritizes_mapped_and_preserves_products(
    tmp_path: Path,
) -> None:
    def seed_handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path == "/api/personalish/v1/blocks/listings":
            return httpx.Response(
                200,
                json={
                    "data": [
                        {"id": 4001, "name": "Chuột unmapped"},
                        {"id": 4002, "name": "Chuột mapped"},
                        {"id": 4003, "name": "Chuột zero review"},
                    ],
                    "paging": {"current_page": 1, "last_page": 1},
                },
            )
        if path.startswith("/api/v2/products/"):
            pid = int(path.rsplit("/", 1)[-1])
            review_cnt = 0 if pid == 4003 else 5
            return httpx.Response(
                200,
                json=_detail_payload(
                    pid,
                    price=1_000_000,
                    review_count=review_cnt,
                    current_seller={
                        "id": 1,
                        "name": "Tiki Trading",
                        "product_id": str(pid * 10),
                        "is_official": True,
                    },
                ),
            )
        return httpx.Response(404)

    seed = extract_tiki(
        crawl_date=date(2026, 12, 8),
        categories=[ProductCategory.WIRELESS_MOUSE],
        skip_reviews=True,
        output_dir=tmp_path,
        transport=httpx.MockTransport(seed_handler),
        sleep_fn=lambda _: None,
        target_per_category=3,
    )
    # Inject extra out-of-range & excluded rows directly into products.parquet to verify
    # reviews-only filters legacy Bronze files as well.
    legacy_products = list(seed.products) + [
        seed.products[0].model_copy(update={"product_id": 4004, "price": 100_000}),
        seed.products[0].model_copy(
            update={
                "product_id": 4005,
                "category": ProductCategory.MECHANICAL_KEYBOARD,
                "name": "Bàn phím giả cơ RGB",
                "price": 500_000,
            }
        ),
    ]
    tiki_extractor._write_products_parquet(
        products=legacy_products,
        output_dir=tmp_path,
        crawl_date=date(2026, 12, 8),
    )
    products_before = seed.products_path.read_bytes()

    mapping_csv = tmp_path / "dim_product_mapping.csv"
    mapping_csv.write_text(
        "canonical_product_id,source,platform_product_id,canonical_name,category,brand_name,"
        "match_confidence,verified_by\n"
        "CP_0001,tiki,4002,Chuột mapped,wireless_mouse,Logitech,1.0,TV2\n"
        "CP_0001,cellphones,CPS123,Chuột mapped,wireless_mouse,Logitech,1.0,TV2\n",
        encoding="utf-8",
    )

    review_order: list[str] = []

    def review_only_handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path in ("/api/personalish/v1/blocks/listings",) or path.startswith("/api/v2/products/"):
            raise AssertionError(f"Stage 1/2 endpoint must not be called: {path}")
        if path == "/api/v2/reviews":
            pid = request.url.params["product_id"]
            review_order.append(pid)
            rid = 80000 + int(pid)
            return httpx.Response(
                200,
                json={
                    "data": [
                        _review_payload(
                            rid,
                            int(pid),
                            int(request.url.params["spid"]),
                            seller={"id": 1},
                            content=f"Review cho {pid}",
                        )
                    ],
                    "paging": {"current_page": 1, "last_page": 1},
                },
            )
        return httpx.Response(404)

    rev_res = extract_tiki_reviews(
        crawl_date=date(2026, 12, 8),
        output_dir=tmp_path,
        mapping_path=mapping_csv,
        transport=httpx.MockTransport(review_only_handler),
        sleep_fn=lambda _: None,
    )

    assert review_order == ["4002", "4001"]
    assert [r.product_id for r in rev_res.reviews] == [4002, 4001]
    assert rev_res.products == []
    assert seed.products_path.read_bytes() == products_before
    assert rev_res.reviews_path is not None and rev_res.reviews_path.exists()

    # Resume skips products that already yielded reviews (no new HTTP calls needed).
    review_order.clear()
    resumed_rev = extract_tiki_reviews(
        crawl_date=date(2026, 12, 8),
        output_dir=tmp_path,
        mapping_path=mapping_csv,
        resume=True,
        transport=httpx.MockTransport(review_only_handler),
        sleep_fn=lambda _: None,
    )
    assert review_order == []
    assert [r.review_id for r in resumed_rev.reviews] == [84002, 84001]

    # Missing products.parquet fails fast with TikiExtractionError.
    with pytest.raises(TikiExtractionError):
        extract_tiki_reviews(
            crawl_date=date(2026, 12, 9),
            output_dir=tmp_path,
            transport=httpx.MockTransport(review_only_handler),
            sleep_fn=lambda _: None,
        )


def test_cli_new_flags_target_resume_reviews_only_and_validation(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    captured_products: dict[str, Any] = {}
    captured_reviews: dict[str, Any] = {}

    def fake_extract_tiki(**kwargs: Any) -> tiki_extractor.ExtractionResult:
        captured_products.update(kwargs)
        out = tmp_path / "crawl_date=2026-12-08" / "products.parquet"
        return tiki_extractor.ExtractionResult(
            crawl_date=kwargs["crawl_date"],
            products=[],
            reviews=[],
            products_path=out,
            reviews_path=None,
        )

    def fake_extract_reviews(**kwargs: Any) -> tiki_extractor.ExtractionResult:
        captured_reviews.update(kwargs)
        out = tmp_path / "crawl_date=2026-12-08" / "products.parquet"
        rev = tmp_path / "crawl_date=2026-12-08" / "reviews.parquet"
        return tiki_extractor.ExtractionResult(
            crawl_date=kwargs["crawl_date"],
            products=[],
            reviews=[],
            products_path=out,
            reviews_path=rev,
        )

    monkeypatch.setattr(tiki_extractor, "extract_tiki", fake_extract_tiki)
    monkeypatch.setattr(tiki_extractor, "extract_tiki_reviews", fake_extract_reviews)

    exit_code = main(
        [
            "--crawl-date",
            "2026-12-08",
            "--skip-reviews",
            "--target-per-category",
            "250",
            "--resume",
        ]
    )
    assert exit_code == 0
    assert captured_products["target_per_category"] == 250
    assert captured_products["resume"] is True
    assert captured_products["skip_reviews"] is True
    assert captured_products["hybrid_discovery"] is True

    assert main(["--crawl-date", "2026-12-08", "--reviews-only", "--resume"]) == 0
    assert captured_reviews["crawl_date"] == date(2026, 12, 8)
    assert captured_reviews["resume"] is True

    with pytest.raises(SystemExit) as bad_target:
        main(["--target-per-category", "0"])
    assert bad_target.value.code != 0

    with pytest.raises(SystemExit) as conflict_flags:
        main(["--skip-reviews", "--reviews-only"])
    assert conflict_flags.value.code != 0


def test_hybrid_discovery_brand_first_capped_then_top_seller(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        tiki_extractor,
        "OVERLAP_BRAND_QUERIES",
        {ProductCategory.POWER_BANK: ("baseus",)},
    )
    listing_params: list[dict[str, str]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path == "/api/personalish/v1/blocks/listings":
            params = dict(request.url.params)
            listing_params.append(params)
            if params.get("q") == "baseus":
                return httpx.Response(200, json=_listing_payload([11, 12, 13], page=1, last_page=1))
            return httpx.Response(
                200, json=_listing_payload([21, 22, 23, 24], page=1, last_page=1)
            )
        if path.startswith("/api/v2/products/"):
            pid = int(path.rsplit("/", 1)[-1])
            return httpx.Response(
                200,
                json=_detail_payload(
                    pid,
                    current_seller={
                        "id": 1,
                        "name": "Tiki Trading",
                        "product_id": str(pid * 10),
                        "is_official": True,
                    },
                ),
            )
        return httpx.Response(404)

    res = extract_tiki(
        crawl_date=date(2026, 12, 8),
        categories=[ProductCategory.POWER_BANK],
        skip_reviews=True,
        output_dir=tmp_path,
        transport=httpx.MockTransport(handler),
        sleep_fn=lambda _: None,
        target_per_category=4,
        hybrid_discovery=True,
    )

    assert [p.product_id for p in res.products] == [11, 12, 21, 22]
    assert listing_params
    assert all(p.get("sort") == "top_seller" for p in listing_params)
    assert any(p.get("q") == "baseus" for p in listing_params)


def test_hybrid_keyboard_extra_category_1830_filters_wired_membrane(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(tiki_extractor, "OVERLAP_BRAND_QUERIES", {})
    detail_calls: list[int] = []

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path == "/api/personalish/v1/blocks/listings":
            cat = request.url.params["category"]
            if cat == "5267":
                return httpx.Response(200, json=_listing_payload([31], page=1, last_page=1))
            if cat == "1830":
                return httpx.Response(
                    200,
                    json={
                        "data": [
                            {"id": 41, "name": "Bàn phím có dây Logitech K120"},
                            {"id": 42, "name": "Bàn phím không dây Logitech K380"},
                            {"id": 43, "name": "Bàn phím cơ Rapoo V500"},
                        ],
                        "paging": {"current_page": 1, "last_page": 1},
                    },
                )
        if path.startswith("/api/v2/products/"):
            pid = int(path.rsplit("/", 1)[-1])
            detail_calls.append(pid)
            return httpx.Response(
                200,
                json=_detail_payload(
                    pid,
                    current_seller={
                        "id": 1,
                        "name": "Tiki Trading",
                        "product_id": str(pid * 10),
                        "is_official": True,
                    },
                ),
            )
        return httpx.Response(404)

    res = extract_tiki(
        crawl_date=date(2026, 12, 8),
        categories=[ProductCategory.MECHANICAL_KEYBOARD],
        skip_reviews=True,
        output_dir=tmp_path,
        transport=httpx.MockTransport(handler),
        sleep_fn=lambda _: None,
        target_per_category=10,
        hybrid_discovery=True,
    )

    assert [p.product_id for p in res.products] == [31, 42, 43]
    assert 41 not in detail_calls
