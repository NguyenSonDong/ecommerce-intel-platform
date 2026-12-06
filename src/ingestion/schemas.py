"""Pydantic V2 data contracts and PII redaction for Bronze ingestion."""

import math
import numbers
import re
from datetime import UTC, date, datetime
from enum import StrEnum
from typing import Annotated, Any, Literal, Self

from pydantic import (
    AnyHttpUrl,
    BaseModel,
    BeforeValidator,
    ConfigDict,
    Field,
    TypeAdapter,
    model_validator,
)

_HTTP_URL_ADAPTER = TypeAdapter(AnyHttpUrl)
_DATETIME_ADAPTER = TypeAdapter(datetime)

_INVISIBLE_RE = re.compile(r"[\u200b\u200c\ufeff\u00ad]")
_EMAIL_RE = re.compile(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}")
_SEP = r"(?:\s*[-.]\s*|\s+)"
_MOBILE_SUB = (
    r"[135789](?:"
    rf"\d{{8}}"
    rf"|\d{{2}}{_SEP}\d{{3}}{_SEP}\d{{3}}"
    rf"|\d{{2}}{_SEP}\d{{6}}"
    rf"|\d{_SEP}\d{{3}}{_SEP}\d{{4}}"
    rf"|\d{_SEP}\d{{4}}{_SEP}\d{{3}}"
    rf"|\d{_SEP}\d{{7}}"
    rf"|\d{{2}}(?:{_SEP}\d{{2}}){{3}}"
    rf"|\d{_SEP}\d{{3}}(?:{_SEP}\d{{2}}){{2}}"
    rf"|{_SEP}\d{{2}}(?:{_SEP}\d{{2}}){{3}}"
    rf"|\d{{4}}{_SEP}\d{{4}}"
    rf"|\d{{3}}{_SEP}\d{{5}}"
    rf"|{_SEP}\d{{4}}{_SEP}\d{{4}}"
    r")"
)
_LANDLINE_SUB = (
    r"2(?:"
    rf"\d{{9}}"
    rf"|\d{_SEP}\d{{4}}{_SEP}\d{{4}}"
    rf"|\d{_SEP}\d{{3}}{_SEP}\d{{5}}"
    rf"|\d{_SEP}\d{{8}}"
    rf"|\d{{2}}{_SEP}\d{{4}}{_SEP}\d{{3}}"
    rf"|\d{{2}}{_SEP}\d{{3}}{_SEP}\d{{4}}"
    rf"|\d{{2}}{_SEP}\d{{7}}"
    r")"
)
_PAREN_LOCAL = (
    r"\(0(?:"
    rf"[135789]\d\)\s*(?:\d{{3}}{_SEP}\d{{4}}|\d{{7}})"
    rf"|[135789]\d{{2}}\)\s*(?:\d{{3}}{_SEP}\d{{3}}|\d{{6}})"
    rf"|2\d\)\s*(?:\d{{4}}{_SEP}\d{{4}}|\d{{8}})"
    rf"|2\d{{2}}\)\s*(?:\d{{4}}{_SEP}\d{{3}}|\d{{3}}{_SEP}\d{{4}}|\d{{7}})"
    r")"
)
_INTL_PREFIX = r"(?:\(\+?84\)|\+?84)(?:[\s.-]*\(0\)|[\s.-]*0)?[\s.-]*"
_PHONE_RE = re.compile(
    r"(?<!\d)(?:"
    rf"{_INTL_PREFIX}(?:{_MOBILE_SUB}|{_LANDLINE_SUB})"
    rf"|0(?:{_MOBILE_SUB}|{_LANDLINE_SUB})"
    rf"|{_PAREN_LOCAL}"
    r")(?!\d|:\d)"
)
_NATIONAL_ID_RE = re.compile(
    r"(?i)(?<![A-Za-zÀ-ỹ])"
    r"(?:cccd|cmnd|cmtnd|cmt|căn\s+cước(?:\s+công\s+dân)?|chứng\s+minh(?:\s+nhân\s+dân|\s+thư)?)"
    r"(?:\s+(?:của\s+(?:tôi|mình)|cá\s+nhân|số|so)){0,2}"
    r"\s*[:#\-]?\s*"
    r"\d(?:[\s.-]*\d){8,11}"
    r"(?!\d)"
)
_MAX_INT64 = (1 << 63) - 1
_ISO_DATE_RE = re.compile(r"\d{4}-\d{2}-\d{2}")
_NUMERIC_STR_RE = re.compile(r"[+-]?(?:\d+(?:\.\d*)?|\.\d+)(?:[eE][+-]?\d+)?")


class ProductCategory(StrEnum):
    """Canonical in-scope categories defined for the platform."""

    WIRELESS_EARBUDS = "wireless_earbuds"
    POWER_BANK = "power_bank"
    WIRELESS_MOUSE = "wireless_mouse"
    MECHANICAL_KEYBOARD = "mechanical_keyboard"
    MINI_BLUETOOTH_SPEAKER = "mini_bluetooth_speaker"


class RetailSource(StrEnum):
    """Supported Vietnamese tech retail chains."""

    CELLPHONES = "cellphones"
    FPTSHOP = "fptshop"


def redact_pii(text: str) -> str:
    """Mask email addresses, Vietnamese phone numbers, and ID numbers in review text."""
    # shortcut: masks email/phone/ID only (not free-text names/addresses); upgrade to NER if needed.
    cleaned = _INVISIBLE_RE.sub("", text)
    cleaned = _EMAIL_RE.sub("[REDACTED_EMAIL]", cleaned)
    cleaned = _NATIONAL_ID_RE.sub("[REDACTED_ID]", cleaned)
    return _PHONE_RE.sub("[REDACTED_PHONE]", cleaned)


def _is_numpy_scalar(value: Any, name: str) -> bool:
    return type(value).__module__ == "numpy" and type(value).__name__ == name


def _reject_bool(value: Any) -> Any:
    if isinstance(value, bool) or _is_numpy_scalar(value, "bool_"):
        raise ValueError("Boolean is not allowed for numeric or temporal fields.")
    return value


def _coerce_optional_bool(value: Any) -> Any:
    return bool(value) if _is_numpy_scalar(value, "bool_") else value


def _require_strict_bool(value: Any) -> bool:
    if isinstance(value, bool):
        return value
    if _is_numpy_scalar(value, "bool_"):
        return bool(value)
    raise ValueError("Value must be a boolean.")


def _normalize_enum_str(value: Any) -> Any:
    return value.strip().lower() if isinstance(value, str) else value


def _require_lower_non_empty_str(value: Any) -> str:
    return _require_non_empty_str(value).lower()


def _strip_to_none(value: Any) -> Any:
    if isinstance(value, str):
        stripped = _INVISIBLE_RE.sub("", value).strip()
        return stripped or None
    return value


def _require_non_empty_str(value: Any) -> str:
    if not isinstance(value, str):
        raise ValueError("Value must be a string.")
    stripped = _INVISIBLE_RE.sub("", value).strip()
    if not stripped:
        raise ValueError("String must not be blank.")
    return stripped


def _clean_review_content(value: Any) -> str:
    stripped = _require_non_empty_str(value)
    return redact_pii(stripped).strip()


def _validate_http_url(value: Any) -> str:
    if not isinstance(value, str):
        raise ValueError("URL must be a string.")
    return str(_HTTP_URL_ADAPTER.validate_python(value.strip()))


def _parse_strict_date(value: Any) -> date:
    if isinstance(value, datetime):
        if value != value:
            raise ValueError("crawl_date must not be NaT.")
        if value.time() != datetime.min.time():
            raise ValueError("crawl_date datetime must not have a non-zero time component.")
        return value.date()
    if isinstance(value, date):
        return value
    if isinstance(value, str):
        stripped = value.strip()
        # Require YYYY-MM-DD so numeric strings or epochs do not silently coerce to dates.
        if not _ISO_DATE_RE.fullmatch(stripped):
            raise ValueError("crawl_date string must be in YYYY-MM-DD format.")
        return date.fromisoformat(stripped)
    raise ValueError("crawl_date must be a date or ISO YYYY-MM-DD string.")


def _epoch_to_utc(epoch: numbers.Real) -> datetime:
    try:
        numeric = float(epoch)
    except (OverflowError, TypeError, ValueError) as exc:
        raise ValueError("Epoch timestamp is out of valid datetime range.") from exc
    if not math.isfinite(numeric) or numeric <= 0:
        raise ValueError("Epoch timestamp must be a positive finite number.")
    # Treat >= 1e10 as milliseconds (1970-04-26+ in ms; seconds up to year 2286 fit Windows range).
    seconds = numeric / 1000.0 if numeric >= 1e10 else numeric
    try:
        return datetime.fromtimestamp(seconds, tz=UTC)
    except (OverflowError, OSError, ValueError) as exc:
        raise ValueError("Epoch timestamp is out of valid datetime range.") from exc


def _to_utc_datetime(dt: datetime) -> datetime:
    try:
        utc_dt = dt.replace(tzinfo=UTC) if dt.tzinfo is None else dt.astimezone(UTC)
    except (OverflowError, OSError, ValueError) as exc:
        raise ValueError("Datetime is out of valid UTC range.") from exc
    # Convert datetime subclasses (e.g., pd.Timestamp) to plain datetime instances.
    if type(utc_dt) is not datetime:
        return datetime(
            utc_dt.year,
            utc_dt.month,
            utc_dt.day,
            utc_dt.hour,
            utc_dt.minute,
            utc_dt.second,
            utc_dt.microsecond,
            tzinfo=UTC,
        )
    return utc_dt


def _parse_utc_datetime(value: Any) -> datetime:
    _reject_bool(value)
    # NumPy 1.x timedelta64 inherits from signedinteger (numbers.Real) but is not an epoch.
    if _is_numpy_scalar(value, "timedelta64"):
        raise ValueError("Timedelta is not allowed for datetime fields.")
    if isinstance(value, numbers.Real):
        return _epoch_to_utc(value)
    if isinstance(value, datetime):
        if value != value:
            raise ValueError("review_created_at must not be NaT.")
        return _to_utc_datetime(value)
    if isinstance(value, str):
        stripped = value.strip()
        if _NUMERIC_STR_RE.fullmatch(stripped):
            return _epoch_to_utc(float(stripped))
        return _to_utc_datetime(_DATETIME_ADAPTER.validate_python(stripped))
    raise ValueError("Invalid datetime value.")


def _parse_quantity_sold(value: Any) -> Any:
    return value.get("value") if isinstance(value, dict) else value


PositiveInt = Annotated[int, BeforeValidator(_reject_bool), Field(gt=0, le=_MAX_INT64)]
NonNegativeInt = Annotated[int, BeforeValidator(_reject_bool), Field(ge=0, le=_MAX_INT64)]
RatingScore = Annotated[float, BeforeValidator(_reject_bool), Field(ge=0.0, le=5.0)]
DiscountPercent = Annotated[float, BeforeValidator(_reject_bool), Field(ge=0.0, le=100.0)]
NonEmptyStr = Annotated[str, BeforeValidator(_require_non_empty_str)]
OptionalText = Annotated[str | None, BeforeValidator(_strip_to_none)]
CrawlDate = Annotated[date, BeforeValidator(_parse_strict_date)]
UtcDatetime = Annotated[datetime, BeforeValidator(_parse_utc_datetime)]
HttpUrlStr = Annotated[str, BeforeValidator(_validate_http_url)]
NormalizedCategory = Annotated[ProductCategory, BeforeValidator(_normalize_enum_str)]
NormalizedSourceStr = Annotated[str, BeforeValidator(_require_lower_non_empty_str)]
StrictBool = Annotated[bool, BeforeValidator(_require_strict_bool)]


class _BronzeModel(BaseModel):
    model_config = ConfigDict(
        extra="ignore",
        str_strip_whitespace=True,
        allow_inf_nan=False,
        hide_input_in_errors=True,
    )


class TikiProduct(_BronzeModel):
    """Bronze schema for a Tiki seller-level product offer."""

    source: Annotated[Literal["tiki"], BeforeValidator(_normalize_enum_str)] = "tiki"
    product_id: PositiveInt
    spid: PositiveInt
    name: NonEmptyStr
    brand_name: OptionalText = None
    category: NormalizedCategory
    price: PositiveInt
    original_price: NonNegativeInt | None = None
    discount_rate: DiscountPercent | None = None
    quantity_sold: Annotated[NonNegativeInt | None, BeforeValidator(_parse_quantity_sold)] = None
    rating_average: RatingScore | None = None
    review_count: NonNegativeInt | None = None
    seller_id: PositiveInt
    seller_name: NonEmptyStr
    is_official_store: Annotated[bool | None, BeforeValidator(_coerce_optional_bool)] = None
    crawl_date: CrawlDate

    @model_validator(mode="after")
    def _check_price_consistency(self) -> Self:
        if (
            self.original_price is not None
            and self.original_price > 0
            and self.original_price < self.price
        ):
            raise ValueError("original_price must be greater than or equal to price.")
        return self


class RetailProduct(_BronzeModel):
    """Bronze schema for a retail benchmark product (CellphoneS / FPT Shop)."""

    retail_source: NormalizedSourceStr = "cellphones"
    retail_sku: NonEmptyStr
    product_name: NonEmptyStr
    brand_name: OptionalText = None
    category: NormalizedCategory
    sale_price: PositiveInt
    listed_price: NonNegativeInt | None = None
    promo_label: OptionalText = None
    in_stock_status: StrictBool = True
    product_url: HttpUrlStr
    crawl_date: CrawlDate

    @model_validator(mode="after")
    def _check_price_consistency(self) -> Self:
        if (
            self.listed_price is not None
            and self.listed_price > 0
            and self.listed_price < self.sale_price
        ):
            raise ValueError("listed_price must be greater than or equal to sale_price.")
        return self


class TikiReview(_BronzeModel):
    """Bronze schema for a Tiki review with buyer PII fields dropped and text redacted."""

    review_id: PositiveInt
    product_id: PositiveInt
    spid: PositiveInt
    # Nullable when Tiki omits seller.id; downstream marts aggregate these at product level only.
    seller_id: PositiveInt | None = None
    review_rating: Annotated[int, BeforeValidator(_reject_bool), Field(ge=1, le=5)]
    review_content: Annotated[str, BeforeValidator(_clean_review_content)]
    review_created_at: UtcDatetime
    crawl_date: CrawlDate


TikiProductSchema = TikiProduct
TikiReviewSchema = TikiReview
RetailProductSchema = RetailProduct


__all__ = [
    "ProductCategory",
    "RetailProduct",
    "RetailProductSchema",
    "RetailSource",
    "TikiProduct",
    "TikiProductSchema",
    "TikiReview",
    "TikiReviewSchema",
    "redact_pii",
]
