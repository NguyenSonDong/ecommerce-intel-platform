"""Unit tests for Bronze ingestion schemas and PII redaction."""

from datetime import UTC, date, datetime, timedelta, timezone
from pathlib import Path

import duckdb
import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from pydantic import ValidationError

import src.ingestion.schemas as schemas_mod
from src.ingestion.schemas import (
    ProductCategory,
    RetailProduct,
    RetailProductSchema,
    RetailSource,
    TikiProduct,
    TikiProductSchema,
    TikiReview,
    TikiReviewSchema,
    redact_pii,
)


def _valid_tiki_product(**overrides: object) -> dict[str, object]:
    payload: dict[str, object] = {
        "product_id": 274012345,
        "spid": 274012346,
        "name": "Tai nghe Bluetooth Sony WF-C500",
        "brand_name": "Sony",
        "category": "wireless_earbuds",
        "price": 1_490_000,
        "original_price": 2_290_000,
        "discount_rate": 35.0,
        "quantity_sold": {"text": "Đã bán 120", "value": 120},
        "rating_average": 4.8,
        "review_count": 42,
        "seller_id": 1,
        "seller_name": "Tiki Trading",
        "is_official_store": True,
        "crawl_date": "2026-12-04",
    }
    payload.update(overrides)
    return payload


def _valid_retail_product(**overrides: object) -> dict[str, object]:
    payload: dict[str, object] = {
        "retail_source": "cellphones",
        "retail_sku": "CPS-SONY-WFC500",
        "product_name": "Tai nghe không dây Sony WF-C500",
        "brand_name": "Sony",
        "category": "wireless_earbuds",
        "sale_price": 1_550_000,
        "listed_price": 2_290_000,
        "promo_label": "Giảm thêm 5% qua cổng thanh toán",
        "in_stock_status": True,
        "product_url": "https://cellphones.com.vn/tai-nghe-khong-day-sony-wf-c500.html",
        "crawl_date": date(2026, 12, 4),
    }
    payload.update(overrides)
    return payload


def _valid_tiki_review(**overrides: object) -> dict[str, object]:
    payload: dict[str, object] = {
        "review_id": 987654321,
        "product_id": 274012345,
        "spid": 274012346,
        "seller_id": 1,
        "review_rating": 5,
        "review_content": "Tai nghe nghe ổn, pin trâu, đóng gói cẩn thận.",
        "review_created_at": 1733299200,
        "crawl_date": "2026-12-04",
    }
    payload.update(overrides)
    return payload


def test_tiki_product_valid_and_normalizes_fields() -> None:
    product = TikiProduct.model_validate(
        _valid_tiki_product(
            name="  Sạc dự phòng Anker 10000mAh  ",
            brand_name="   ",
            category="  POWER_BANK ",
            price=650_000,
            original_price=650_000,
            discount_rate=0,
            quantity_sold={"text": "Đã bán 50", "value": 50},
        )
    )

    assert product.source == "tiki"
    assert product.name == "Sạc dự phòng Anker 10000mAh"
    assert product.brand_name is None
    assert product.category is ProductCategory.POWER_BANK
    assert product.quantity_sold == 50
    assert product.crawl_date == date(2026, 12, 4)


def test_tiki_product_quantity_sold_accepts_int() -> None:
    assert TikiProduct.model_validate(_valid_tiki_product(quantity_sold=77)).quantity_sold == 77


@pytest.mark.parametrize(
    ("raw_category", "expected"),
    [
        ("wireless_earbuds", ProductCategory.WIRELESS_EARBUDS),
        ("POWER_BANK", ProductCategory.POWER_BANK),
        ("  Wireless_Mouse ", ProductCategory.WIRELESS_MOUSE),
        ("MECHANICAL_KEYBOARD", ProductCategory.MECHANICAL_KEYBOARD),
        ("mini_bluetooth_speaker", ProductCategory.MINI_BLUETOOTH_SPEAKER),
    ],
)
def test_product_category_accepts_all_five_v3_categories(
    raw_category: str, expected: ProductCategory
) -> None:
    assert len(ProductCategory) == 5
    tiki = TikiProduct.model_validate(_valid_tiki_product(category=raw_category))
    retail = RetailProduct.model_validate(_valid_retail_product(category=raw_category))
    assert tiki.category is expected
    assert retail.category is expected
    for legacy_category in ("keyboard", "bluetooth_speaker"):
        with pytest.raises(ValidationError):
            TikiProduct.model_validate(_valid_tiki_product(category=legacy_category))
        with pytest.raises(ValidationError):
            RetailProduct.model_validate(_valid_retail_product(category=legacy_category))


def test_tiki_product_preserves_null_metrics_and_optional_original_price() -> None:
    explicit_null = TikiProduct.model_validate(
        _valid_tiki_product(
            original_price=None,
            discount_rate=None,
            quantity_sold=None,
            rating_average=None,
            review_count=None,
            is_official_store=None,
        )
    )
    assert explicit_null.original_price is None
    assert explicit_null.discount_rate is None
    assert explicit_null.quantity_sold is None
    assert explicit_null.rating_average is None
    assert explicit_null.review_count is None
    assert explicit_null.is_official_store is None

    omitted_payload = _valid_tiki_product()
    for key in (
        "original_price",
        "discount_rate",
        "quantity_sold",
        "rating_average",
        "review_count",
        "is_official_store",
    ):
        omitted_payload.pop(key)
    omitted = TikiProduct.model_validate(omitted_payload)
    assert omitted.original_price is None
    assert omitted.discount_rate is None
    assert omitted.quantity_sold is None
    assert omitted.rating_average is None
    assert omitted.review_count is None
    assert omitted.is_official_store is None

    missing_sold_val = TikiProduct.model_validate(
        _valid_tiki_product(quantity_sold={"text": "Chưa bán"})
    )
    assert missing_sold_val.quantity_sold is None
    null_sold_val = TikiProduct.model_validate(
        _valid_tiki_product(quantity_sold={"text": "Chưa bán", "value": None})
    )
    assert null_sold_val.quantity_sold is None


def test_tiki_product_accepts_numpy_scalars_and_rejects_numpy_bool_on_numeric() -> None:
    product = TikiProduct.model_validate(
        _valid_tiki_product(
            product_id=np.int64(10),
            price=np.int64(500_000),
            original_price=np.int64(650_000),
            rating_average=np.float64(4.5),
            is_official_store=np.bool_(True),
        )
    )
    assert product.product_id == 10
    assert product.is_official_store is True
    assert (
        TikiProduct.model_validate(
            _valid_tiki_product(is_official_store=np.bool_(False))
        ).is_official_store
        is False
    )

    for field in (
        "product_id",
        "price",
        "original_price",
        "discount_rate",
        "rating_average",
        "review_count",
        "quantity_sold",
    ):
        for invalid_bool in (np.bool_(True), np.bool_(False)):
            with pytest.raises(ValidationError):
                TikiProduct.model_validate(_valid_tiki_product(**{field: invalid_bool}))


@pytest.mark.parametrize(
    "overrides",
    [
        {"product_id": 0},
        {"product_id": 1 << 63},
        {"product_id": True},
        {"spid": -1},
        {"spid": True},
        {"seller_id": 0},
        {"name": "   "},
        {"name": "\u200b\ufeff"},
        {"seller_name": ""},
        {"category": "laptop"},
        {"price": 0},
        {"price": -100},
        {"price": 1 << 63},
        {"price": True},
        {"original_price": -1},
        {"original_price": True},
        {"price": 2_000_000, "original_price": 1_500_000},
        {"source": "shopee"},
        {"source": ""},
        {"source": None},
        {"discount_rate": -0.1},
        {"discount_rate": 100.1},
        {"rating_average": -1.0},
        {"rating_average": 5.1},
        {"rating_average": float("nan")},
        {"rating_average": float("inf")},
        {"quantity_sold": -1},
        {"quantity_sold": {"text": "bad", "value": -3}},
        {"quantity_sold": {"text": "bad", "value": True}},
        {"review_count": -1},
        {"crawl_date": 20261204},
        {"crawl_date": 1733270400},
        {"crawl_date": "1733270400"},
        {"crawl_date": "20261204"},
        {"crawl_date": datetime(2026, 12, 4, 8, 0, 0)},
        {"crawl_date": pd.NaT},
        {"crawl_date": True},
    ],
)
def test_tiki_product_rejects_invalid_values(overrides: dict[str, object]) -> None:
    with pytest.raises(ValidationError):
        TikiProduct.model_validate(_valid_tiki_product(**overrides))


def test_retail_product_valid_and_plain_url_str() -> None:
    product = RetailProduct.model_validate(
        _valid_retail_product(
            retail_source="  FptShop ",
            category="Wireless_Earbuds",
            listed_price=None,
            promo_label="   ",
            in_stock_status=False,
        )
    )

    assert product.retail_source == RetailSource.FPTSHOP
    assert product.category is ProductCategory.WIRELESS_EARBUDS
    assert product.listed_price is None
    assert product.promo_label is None
    assert product.in_stock_status is False
    assert type(product.product_url) is str
    assert type(product.model_dump()["product_url"]) is str

    cellphones = RetailProduct.model_validate(_valid_retail_product(retail_source=" CellphoneS "))
    assert cellphones.retail_source == RetailSource.CELLPHONES

    other_chain = RetailProduct.model_validate(
        _valid_retail_product(
            retail_source="  TheGioiDiDong ",
            in_stock_status=np.bool_(True),
        )
    )
    assert other_chain.retail_source == "thegioididong"
    assert other_chain.in_stock_status is True


def test_zero_original_and_listed_price_allowed_while_invalid_prices_rejected() -> None:
    tiki_zero = TikiProductSchema.model_validate(
        _valid_tiki_product(price=1_490_000, original_price=0)
    )
    retail_zero = RetailProductSchema.model_validate(
        _valid_retail_product(sale_price=1_550_000, listed_price=0)
    )
    assert tiki_zero.original_price == 0
    assert retail_zero.listed_price == 0

    for bad_tiki in (
        {"original_price": -1},
        {"price": 1_490_000, "original_price": 1},
        {"price": 1_490_000, "original_price": 1_489_999},
    ):
        with pytest.raises(ValidationError):
            TikiProductSchema.model_validate(_valid_tiki_product(**bad_tiki))

    for bad_retail in (
        {"listed_price": -1},
        {"sale_price": 1_550_000, "listed_price": 1},
        {"sale_price": 1_550_000, "listed_price": 1_549_999},
    ):
        with pytest.raises(ValidationError):
            RetailProductSchema.model_validate(_valid_retail_product(**bad_retail))


def test_tiki_product_default_source_and_retail_defaults() -> None:
    tiki_payload = _valid_tiki_product()
    assert "source" not in tiki_payload
    tiki = TikiProductSchema.model_validate(tiki_payload)
    assert tiki.source == "tiki"
    assert TikiProductSchema.model_validate(_valid_tiki_product(source=" TIKI ")).source == "tiki"

    retail_payload = _valid_retail_product()
    retail_payload.pop("retail_source")
    retail_payload.pop("in_stock_status")
    retail = RetailProductSchema.model_validate(retail_payload)
    assert retail.retail_source == "cellphones"
    assert retail.in_stock_status is True
    assert (
        RetailProductSchema.model_validate(_valid_retail_product(in_stock_status=False)).in_stock_status
        is False
    )


def test_v3_schema_aliases_and_dunder_all() -> None:
    assert TikiProductSchema is TikiProduct
    assert TikiReviewSchema is TikiReview
    assert RetailProductSchema is RetailProduct
    for exported_name in (
        "ProductCategory",
        "TikiProduct",
        "TikiProductSchema",
        "TikiReview",
        "TikiReviewSchema",
        "RetailProduct",
        "RetailProductSchema",
    ):
        assert exported_name in schemas_mod.__all__
    assert "StockStatus" not in schemas_mod.__all__


@pytest.mark.parametrize(
    "overrides",
    [
        {"retail_source": ""},
        {"retail_source": "   "},
        {"retail_source": None},
        {"retail_source": 123},
        {"retail_sku": "  "},
        {"product_name": ""},
        {"sale_price": 0},
        {"sale_price": True},
        {"listed_price": -1},
        {"listed_price": True},
        {"sale_price": 1_500_000, "listed_price": 1_200_000},
        {"in_stock_status": "available"},
        {"in_stock_status": "in_stock"},
        {"in_stock_status": None},
        {"in_stock_status": 1},
        {"in_stock_status": 0},
        {"product_url": "/tai-nghe-sony.html"},
        {"product_url": "ftp://cellphones.com.vn/item"},
        {"product_url": "not-a-url"},
        {"crawl_date": 20261204},
    ],
)
def test_retail_product_rejects_invalid_values(overrides: dict[str, object]) -> None:
    with pytest.raises(ValidationError):
        RetailProduct.model_validate(_valid_retail_product(**overrides))


def test_tiki_review_allows_nullable_seller() -> None:
    review = TikiReview.model_validate(_valid_tiki_review(seller_id=None))
    assert review.seller_id is None


@pytest.mark.parametrize(
    ("raw_ts", "expected"),
    [
        (1733299200, datetime(2024, 12, 4, 8, 0, 0, tzinfo=UTC)),
        (1733299200000, datetime(2024, 12, 4, 8, 0, 0, tzinfo=UTC)),
        (50_000_000_000, datetime(1971, 8, 2, 16, 53, 20, tzinfo=UTC)),
        ("2026-12-04T15:00:00+07:00", datetime(2026, 12, 4, 8, 0, 0, tzinfo=UTC)),
        (datetime(2026, 12, 4, 8, 0, 0), datetime(2026, 12, 4, 8, 0, 0, tzinfo=UTC)),
        (
            datetime(2026, 12, 4, 15, 0, 0, tzinfo=timezone(timedelta(hours=7))),
            datetime(2026, 12, 4, 8, 0, 0, tzinfo=UTC),
        ),
        (pd.Timestamp("2026-12-04 15:00:00+07:00"), datetime(2026, 12, 4, 8, 0, 0, tzinfo=UTC)),
        ("15000000000.", datetime(1970, 6, 23, 14, 40, 0, tzinfo=UTC)),
        ("1.7332992e12", datetime(2024, 12, 4, 8, 0, 0, tzinfo=UTC)),
        ("1733299200e0", datetime(2024, 12, 4, 8, 0, 0, tzinfo=UTC)),
    ],
)
def test_tiki_review_normalizes_utc_datetimes(raw_ts: object, expected: datetime) -> None:
    review = TikiReview.model_validate(_valid_tiki_review(review_created_at=raw_ts))
    assert type(review.review_created_at) is datetime
    assert review.review_created_at.tzinfo == UTC
    assert review.review_created_at == expected


@pytest.mark.parametrize(
    ("epoch", "expected"),
    [
        (np.int64(1733299200), datetime(2024, 12, 4, 8, 0, 0, tzinfo=UTC)),
        (np.int64(1733299200000), datetime(2024, 12, 4, 8, 0, 0, tzinfo=UTC)),
        (np.int64(1733299200123), datetime(2024, 12, 4, 8, 0, 0, 123000, tzinfo=UTC)),
        (np.int32(1733299200), datetime(2024, 12, 4, 8, 0, 0, tzinfo=UTC)),
        (np.uint64(1733299200), datetime(2024, 12, 4, 8, 0, 0, tzinfo=UTC)),
        (np.float64(1733299200.0), datetime(2024, 12, 4, 8, 0, 0, tzinfo=UTC)),
        (np.float64(1733299200000.0), datetime(2024, 12, 4, 8, 0, 0, tzinfo=UTC)),
        (np.float32(1733299200.0), datetime(2024, 12, 4, 8, 0, 0, tzinfo=UTC)),
    ],
)
def test_tiki_review_accepts_numpy_scalar_epochs(epoch: object, expected: datetime) -> None:
    review = TikiReview.model_validate(_valid_tiki_review(review_created_at=epoch))
    assert review.review_created_at == expected


@pytest.mark.parametrize("rating", [1, 3, 5])
def test_tiki_review_accepts_valid_star_ratings(rating: int) -> None:
    review = TikiReview.model_validate(_valid_tiki_review(review_rating=rating))
    assert review.review_rating == rating


@pytest.mark.parametrize(
    "overrides",
    [
        {"review_id": 0},
        {"review_id": 1 << 63},
        {"product_id": -5},
        {"spid": None},
        {"spid": 0},
        {"seller_id": 0},
        {"review_rating": 0},
        {"review_rating": 6},
        {"review_rating": 4.5},
        {"review_rating": True},
        {"review_rating": np.bool_(True)},
        {"review_content": ""},
        {"review_content": "   \n\t  "},
        {"review_content": "\u200b\ufeff"},
        {"review_content": None},
        {"review_created_at": 0},
        {"review_created_at": -100},
        {"review_created_at": np.int64(0)},
        {"review_created_at": np.int64(-100)},
        {"review_created_at": "0"},
        {"review_created_at": "0."},
        {"review_created_at": ".0"},
        {"review_created_at": "-5"},
        {"review_created_at": "-1."},
        {"review_created_at": "-.5"},
        {"review_created_at": "NaN"},
        {"review_created_at": "Infinity"},
        {"review_created_at": 1e15},
        {"review_created_at": 10**400},
        {"review_created_at": True},
        {"review_created_at": np.bool_(True)},
        {"review_created_at": np.bool_(False)},
        {"review_created_at": np.timedelta64(1, "D")},
        {"review_created_at": np.timedelta64("NaT")},
        {"review_created_at": np.timedelta64(1733299200, "ns")},
        {"review_created_at": float("inf")},
        {"review_created_at": np.float64("nan")},
        {"review_created_at": np.float64("inf")},
        {"review_created_at": pd.NaT},
        {"review_created_at": "0001-01-01T00:00:00+07:00"},
        {"review_created_at": date(2026, 12, 4)},
        {"crawl_date": 1733270400},
        {"crawl_date": "1733270400"},
        {"crawl_date": pd.NaT},
    ],
)
def test_tiki_review_rejects_invalid_values(overrides: dict[str, object]) -> None:
    with pytest.raises(ValidationError):
        TikiReview.model_validate(_valid_tiki_review(**overrides))


def test_tiki_review_strips_buyer_pii_metadata_fields() -> None:
    raw_with_pii = _valid_tiki_review(
        created_by={
            "id": 999111,
            "name": "Nguyễn Văn A",
            "full_name": "Nguyễn Văn A",
            "avatar_url": "https://salt.tikicdn.com/avatar.png",
        },
        customer_id=999111,
        user_id=999111,
        user_name="nguyenvana",
        full_name="Nguyễn Văn A",
        author="Nguyễn Văn A",
        email="nguyenvana@gmail.com",
        phone="0912345678",
        phone_number="+84912345678",
        address="123 Lê Lợi, Q1, TP.HCM",
    )

    review = TikiReview.model_validate(raw_with_pii)
    dumped = review.model_dump()

    assert set(dumped.keys()) == {
        "review_id",
        "product_id",
        "spid",
        "seller_id",
        "review_rating",
        "review_content",
        "review_created_at",
        "crawl_date",
    }
    for forbidden_attr in ("created_by", "customer_id", "user_name", "email", "phone", "address"):
        assert not hasattr(review, forbidden_attr)


def test_validation_error_hides_pii_input_payload() -> None:
    bad_payload = _valid_tiki_review(
        spid=None,
        created_by={"full_name": "Nguyễn Văn Bí Mật", "phone": "0912345678"},
    )
    with pytest.raises(ValidationError) as exc_info:
        TikiReview.model_validate(bad_payload)

    error_text = str(exc_info.value)
    assert "Nguyễn Văn Bí Mật" not in error_text
    assert "0912345678" not in error_text
    assert "created_by" not in error_text


@pytest.mark.parametrize(
    ("raw_text", "expected"),
    [
        (
            "Liên hệ nguyen.van_a+1@gmail.com để nhận hóa đơn.",
            "Liên hệ [REDACTED_EMAIL] để nhận hóa đơn.",
        ),
        (
            "Giao chậm, gọi số 0912345678 hoặc 0987.654.321 nhé.",
            "Giao chậm, gọi số [REDACTED_PHONE] hoặc [REDACTED_PHONE] nhé.",
        ),
        (
            "Zalo hỗ trợ: +84 912-345-678 hoặc (+84) 901 234 567.",
            "Zalo hỗ trợ: [REDACTED_PHONE] hoặc [REDACTED_PHONE].",
        ),
        (
            "Số bàn 028 3822 1234 hoặc dummy 0123456789.",
            "Số bàn [REDACTED_PHONE] hoặc dummy [REDACTED_PHONE].",
        ),
        (
            "Yêu cầu nhập CCCD: 031201012345 và CMND 123456789 là vô lý.",
            "Yêu cầu nhập [REDACTED_ID] và [REDACTED_ID] là vô lý.",
        ),
        (
            "Gọi (0912) 345 678 hoặc (028) 3822 1234 hay 0912  345  678.",
            "Gọi [REDACTED_PHONE] hoặc [REDACTED_PHONE] hay [REDACTED_PHONE].",
        ),
        (
            "Zalo +84 (0) 912 345 678, +840912345678 hoặc 0912\u200b345\u200b678.",
            "Zalo [REDACTED_PHONE], [REDACTED_PHONE] hoặc [REDACTED_PHONE].",
        ),
        (
            "Gọi 09 12 34 56 78, 091234 5678 hoặc 09123 45678.",
            "Gọi [REDACTED_PHONE], [REDACTED_PHONE] hoặc [REDACTED_PHONE].",
        ),
        (
            "CCCD số 031201012345, Căn cước công dân: 031 201 012 345, "
            "Chứng minh nhân dân 123456789.",
            "[REDACTED_ID], [REDACTED_ID], [REDACTED_ID].",
        ),
        (
            "CCCD của tôi: 031201012345 và CCCD: 031  201  012  345.",
            "[REDACTED_ID] và [REDACTED_ID].",
        ),
    ],
)
def test_redact_pii_masks_emails_phones_and_ids(raw_text: str, expected: str) -> None:
    review = TikiReview.model_validate(_valid_tiki_review(review_content=raw_text))
    assert review.review_content == expected
    assert redact_pii(raw_text) == expected


@pytest.mark.parametrize(
    "benign",
    [
        (
            "Sạc dự phòng 10000mAh và 20000mAh sạc nhanh 20W, Bluetooth 5.3, "
            "mua giá 350.000đ (gốc 1.290.000) ngày 03/12/2026 đợt 09-12-2026."
        ),
        "Đặt ngày 01-12-2026 12:30 nhận hàng, đặt từ 03-12-2026 12 tiếng sau giao.",
        "Đặt ngày 03.12.2026 15:00 mới giao, mua 01-12-2026 10 cái lúc 20 giờ.",
        "Tai nghe Sony WH-1000XM5 giá 6.490.000, gọi tổng đài 1900 1234 hoặc 1800 1060.",
        "Mã đơn 031234567890 và 09123456789 đã giao, cmt 5 sao cho shop.",
    ],
)
def test_redact_pii_preserves_benign_product_numbers_and_dates(benign: str) -> None:
    review = TikiReview.model_validate(_valid_tiki_review(review_content=benign))
    assert review.review_content == benign


def test_models_roundtrip_through_json() -> None:
    review = TikiReview.model_validate(
        _valid_tiki_review(seller_id=None, review_content="Email a@b.com")
    )
    reloaded = TikiReview.model_validate_json(review.model_dump_json())
    assert reloaded == review


def test_validated_models_roundtrip_through_parquet_and_duckdb_as_bigint(tmp_path: Path) -> None:
    precise_id = (1 << 53) + 1
    review_schema = pa.schema(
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
    retail_schema = pa.schema(
        [
            ("retail_source", pa.string()),
            ("retail_sku", pa.string()),
            ("product_name", pa.string()),
            ("brand_name", pa.string()),
            ("category", pa.string()),
            ("sale_price", pa.int64()),
            ("listed_price", pa.int64()),
            ("promo_label", pa.string()),
            ("in_stock_status", pa.bool_()),
            ("product_url", pa.string()),
            ("crawl_date", pa.date32()),
        ]
    )
    tiki_product_schema = pa.schema(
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

    rev_mixed = tmp_path / "rev_day1.parquet"
    rev_null = tmp_path / "rev_day2.parquet"
    pq.write_table(
        pa.Table.from_pylist(
            [
                TikiReview.model_validate(
                    _valid_tiki_review(review_id=1, seller_id=precise_id)
                ).model_dump(),
                TikiReview.model_validate(
                    _valid_tiki_review(review_id=2, seller_id=None)
                ).model_dump(),
            ],
            schema=review_schema,
        ),
        rev_mixed,
    )
    pq.write_table(
        pa.Table.from_pylist(
            [
                TikiReview.model_validate(
                    _valid_tiki_review(review_id=3, seller_id=None, crawl_date="2026-12-05")
                ).model_dump()
            ],
            schema=review_schema,
        ),
        rev_null,
    )

    ret_mixed = tmp_path / "ret_day1.parquet"
    ret_null = tmp_path / "ret_day2.parquet"
    pq.write_table(
        pa.Table.from_pylist(
            [
                RetailProduct.model_validate(
                    _valid_retail_product(retail_sku="CPS-1", listed_price=precise_id)
                ).model_dump(),
                RetailProduct.model_validate(
                    _valid_retail_product(retail_sku="CPS-2", brand_name=None, listed_price=None)
                ).model_dump(),
            ],
            schema=retail_schema,
        ),
        ret_mixed,
    )
    pq.write_table(
        pa.Table.from_pylist(
            [
                RetailProduct.model_validate(
                    _valid_retail_product(
                        retail_sku="CPS-3",
                        brand_name=None,
                        listed_price=None,
                        promo_label=None,
                        crawl_date="2026-12-05",
                    )
                ).model_dump()
            ],
            schema=retail_schema,
        ),
        ret_null,
    )

    tiki_mixed = tmp_path / "tiki_day1.parquet"
    tiki_null = tmp_path / "tiki_day2.parquet"
    pq.write_table(
        pa.Table.from_pylist(
            [
                TikiProduct.model_validate(
                    _valid_tiki_product(
                        product_id=1,
                        original_price=precise_id,
                        discount_rate=12.5,
                        quantity_sold=precise_id,
                        rating_average=4.5,
                        review_count=precise_id,
                    )
                ).model_dump(),
                TikiProduct.model_validate(
                    _valid_tiki_product(
                        product_id=2,
                        original_price=None,
                        discount_rate=None,
                        quantity_sold=None,
                        rating_average=None,
                        review_count=None,
                        is_official_store=None,
                    )
                ).model_dump(),
            ],
            schema=tiki_product_schema,
        ),
        tiki_mixed,
    )
    pq.write_table(
        pa.Table.from_pylist(
            [
                TikiProduct.model_validate(
                    _valid_tiki_product(
                        product_id=3,
                        original_price=None,
                        discount_rate=None,
                        quantity_sold=None,
                        rating_average=None,
                        review_count=None,
                        is_official_store=None,
                        crawl_date="2026-12-05",
                    )
                ).model_dump()
            ],
            schema=tiki_product_schema,
        ),
        tiki_null,
    )

    con = duckdb.connect(":memory:")
    for files in ([str(rev_mixed), str(rev_null)], [str(rev_null), str(rev_mixed)]):
        col_types = {
            row[0]: row[1]
            for row in con.execute(f"DESCRIBE SELECT * FROM read_parquet({files!r})").fetchall()
        }
        assert col_types["seller_id"] == "BIGINT"
        rows = con.execute(
            f"SELECT review_id, seller_id FROM read_parquet({files!r}) ORDER BY review_id"
        ).fetchall()
        assert rows == [(1, precise_id), (2, None), (3, None)]

    for files in ([str(ret_mixed), str(ret_null)], [str(ret_null), str(ret_mixed)]):
        col_types = {
            row[0]: row[1]
            for row in con.execute(f"DESCRIBE SELECT * FROM read_parquet({files!r})").fetchall()
        }
        assert col_types["listed_price"] == "BIGINT"
        assert col_types["in_stock_status"] == "BOOLEAN"
        rows = con.execute(
            f"SELECT retail_sku, listed_price FROM read_parquet({files!r}) ORDER BY retail_sku"
        ).fetchall()
        assert rows == [("CPS-1", precise_id), ("CPS-2", None), ("CPS-3", None)]

    for files in ([str(tiki_mixed), str(tiki_null)], [str(tiki_null), str(tiki_mixed)]):
        col_types = {
            row[0]: row[1]
            for row in con.execute(f"DESCRIBE SELECT * FROM read_parquet({files!r})").fetchall()
        }
        assert col_types["original_price"] == "BIGINT"
        assert col_types["quantity_sold"] == "BIGINT"
        assert col_types["review_count"] == "BIGINT"
        assert col_types["discount_rate"] == "DOUBLE"
        assert col_types["rating_average"] == "DOUBLE"
        assert col_types["is_official_store"] == "BOOLEAN"
        rows = con.execute(
            "SELECT product_id, original_price, discount_rate, quantity_sold, "
            "rating_average, review_count, is_official_store "
            f"FROM read_parquet({files!r}) ORDER BY product_id"
        ).fetchall()
        assert rows == [
            (1, precise_id, 12.5, precise_id, 4.5, precise_id, True),
            (2, None, None, None, None, None, None),
            (3, None, None, None, None, None, None),
        ]
