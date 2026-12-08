"""3-layer SKU matching pipeline for Tiki and CellphoneS Bronze Parquet data."""

from __future__ import annotations

import argparse
import glob
import logging
import re
import unicodedata
from collections.abc import Iterable
from pathlib import Path

import pandas as pd
import pyarrow.parquet as pq
from rapidfuzz import fuzz

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
)
logger = logging.getLogger(__name__)

DEFAULT_TIKI_GLOB = "data/bronze/tiki/crawl_date=*/products.parquet"
DEFAULT_RETAIL_GLOBS = (
    "data/bronze/retail/crawl_date=*/retail_product.parquet",
    "data/bronze/retail/crawl_date=*/cellphones_products.parquet",
)
DEFAULT_CANDIDATES_PATH = Path("data/mapping/candidates_review.csv")
DEFAULT_MAPPING_PATH = Path("data/mapping/dim_product_mapping.csv")

NEGATIVE_KEYWORDS: tuple[str, ...] = (
    "combo",
    "túi",
    "ốp",
    "đệm tai",
    "dây sạc",
    "cũ",
    "likenew",
    "nobox",
    "keycap",
    "lót chuột",
    "pad chuột",
    "switch lẻ",
    "feet chuột",
    "bao da loa",
    "giả cơ",
    "soundbar",
)

PRICE_RATIO_THRESHOLD = 0.65
FUZZY_SCORE_THRESHOLD = 82.0
DEFAULT_MAX_BORDERLINE = 60
BORDERLINE_CORE_FLOOR = 70.0

MAPPING_COLUMNS: list[str] = [
    "canonical_product_id",
    "source",
    "platform_product_id",
    "canonical_name",
    "category",
    "brand_name",
    "match_confidence",
    "verified_by",
]

CANDIDATE_COLUMNS: list[str] = [
    "approved",
    "canonical_product_id",
    "category",
    "match_confidence",
    "fuzzy_score",
    "price_ratio",
    "tiki_product_id",
    "tiki_name",
    "tiki_brand",
    "tiki_price",
    "retail_source",
    "retail_sku",
    "retail_name",
    "retail_brand",
    "retail_price",
    "canonical_name",
]

_NON_ALNUM_RE = re.compile(r"[^\w\s]", flags=re.UNICODE)
_WHITESPACE_RE = re.compile(r"\s+")
_HYPHEN_TOKEN_RE = re.compile(r"[a-z0-9]+(?:-[a-z0-9]+)+")
_BOILERPLATE_RE = re.compile(
    r"(?:"
    r"bảo\s+hành\s+\d+\s+tháng(?:\s+1\s+đổi\s+1)?"
    r"|chính\s+hãng\s+apple\s+việt\s+nam"
    r"|hàng\s+chính\s+hãng(?:\s+ash)?"
    r"|chính\s+hãng"
    r"|hàng\s+nhập\s+khẩu"
    r"|nhập\s+khẩu"
    r"|giaphucstore"
    r")",
    flags=re.IGNORECASE,
)
_FEATURE_PHRASES_RE = re.compile(
    r"(?:"
    r"không\s+dây\s+sạc(?=\s|$)"
    r"|(?:tích\s+hợp|đính\s+kèm|kèm(?:\s+theo)?)\s+(?:\d+\s+)?dây\s+sạc"
    r"|\d+\s+dây\s+sạc\s+tích\s+hợp"
    r"|đệm\s+tai\s+(?:siêu\s+êm|êm\s+ái|mềm|thoáng)"
    r")",
    flags=re.IGNORECASE,
)
_MAIN_KEYBOARD_KEYCAP_RE = re.compile(
    r"^\s*bàn\s+phím\s+(?:cơ|gaming|không\s+dây)",
    flags=re.IGNORECASE,
)
_GENERIC_BRAND_TOKENS = frozenset({"chính", "hãng", "official", "việt", "nam", "vietnam", "store"})
_PLACEHOLDER_BRANDS = frozenset({"", "oem", "no brand", "nobrand", "none", "nan", "khác"})
_MODEL_TOKEN_RE = re.compile(r"\b(?=[a-z0-9]*[a-z])(?=[a-z0-9]*\d)[a-z0-9]{2,}\b")
_SPEC_TOKEN_RE = re.compile(
    r"^(?:"
    r"\d+(?:mah|w|wh|v|a|hz|khz|db|m|cm|mm|g|kg|hr|h|c|a1c|c1a)"
    r"|[1-9]c[1-9]a|[1-9]a[1-9]c|[1-9]c|[1-9]a"
    r"|pd\d+(?:w)?|qc\d+(?:\.\d+)?"
    r"|v?\d+d|3d|2d"
    r")$"
)
_CONN_NOISE_TOKENS = frozenset(
    {
        "không",
        "dây",
        "bluetooth",
        "wireless",
        "true",
        "tws",
        "gaming",
        "chống",
        "ồn",
        "chuột",
        "tai",
        "nghe",
        "loa",
        "bàn",
        "phím",
        "cơ",
        "có",
        "pin",
        "sạc",
        "dự",
        "phòng",
        "di",
        "động",
        "công",
        "thái",
        "học",
        "chụp",
        "hỗ",
        "trợ",
        "siêu",
        "nhỏ",
        "gọn",
        "nhanh",
        "tích",
        "hợp",
        "cáp",
        "type",
        "kèm",
        "màn",
        "hình",
        "led",
        "silent",
        "ergonomic",
    }
)
_CORE_CATEGORY_PHRASES_RE = re.compile(
    r"\b(?:"
    r"tai\s+nghe\s+(?:chụp\s+tai|nhét\s+tai|không\s+dây|bluetooth|true\s+wireless|tws)"
    r"|tai\s+nghe"
    r"|loa\s+(?:di\s+động|vi\s+tính|bluetooth)"
    r"|pin\s+sạc\s+dự\s+phòng|sạc\s+dự\s+phòng|pin\s+dự\s+phòng|power\s+bank"
    r"|chuột\s+(?:công\s+thái\s+học|máy\s+tính|chơi\s+game|gaming|không\s+dây|wireless|bluetooth)"
    r"|chuột"
    r"|bàn\s+phím\s+(?:chơi\s+game|game\s+cơ\s+học|cơ\s+gaming|cơ|gaming|không\s+dây|có\s+dây)"
    r"|bàn\s+phím"
    r"|true\s+wireless|wireless|bluetooth|tws|không\s+dây|có\s+dây|chống\s+ồn|silent|công\s+thái\s+học"
    r")\b",
    flags=re.IGNORECASE,
)
_MAH_RE = re.compile(r"\b(\d+(?:[.,]\d+)?)\s*mah\b", flags=re.IGNORECASE)
_WATT_RE = re.compile(r"\b(\d+(?:[.,]\d+)?)\s*w\b", flags=re.IGNORECASE)
_STRIP_NUMERIC_CONTEXT_RE = re.compile(
    r"(?:"
    r"(?:bluetooth|bt|pd|qc|usb|version|ver)\s*\d+(?:\.\d+)?"
    r"|\b\d+(?:[.,]\d+)?\s*"
    r"(?:mah|wh|w|v|a|hz|khz|db|mm|cm|m|g|kg|hr|h|inch|tháng|năm|giờ|lớp|mức|nút|phím|cổng|thiết\s*bị|đổi)\b"
    r"|\bđổi\s*\d+\b"
    r"|\b(?:202[0-9]|19\d{2})\b"
    r")",
    flags=re.IGNORECASE,
)
_VERSION_QUALIFIERS = frozenset(
    {"v2", "v3", "v4", "lite", "mini", "pro", "plus", "ultra", "max", "ghost", "active", "play"}
)
_OVER_EAR_RE = re.compile(
    r"\b(?:chụp\s+tai|over[\s-]?ear|on[\s-]?ear)\b",
    flags=re.IGNORECASE,
)
_IN_EAR_RE = re.compile(
    r"\b(?:true\s+wireless|tws|in[\s-]?ear|open[\s-]?ear|nhét\s+tai)\b",
    flags=re.IGNORECASE,
)
_WIRELESS_PB_RE = re.compile(r"\b(?:không\s+dây|magsafe|qi2?)\b", flags=re.IGNORECASE)


def normalize_text(text: str | None) -> str:
    """Lowercase and normalize Unicode text for keyword and fuzzy checks."""
    if text is None or pd.isna(text):
        return ""
    return unicodedata.normalize("NFC", str(text)).strip().lower()


def clean_product_name(name: str | None) -> str:
    """Normalize a product name and strip boilerplate for RapidFuzz comparison."""
    normalized = normalize_text(name)
    if not normalized:
        return ""
    without_boilerplate = _BOILERPLATE_RE.sub(" ", normalized)
    cleaned = _NON_ALNUM_RE.sub(" ", without_boilerplate.replace("_", " "))
    return _WHITESPACE_RE.sub(" ", cleaned).strip()


def canonical_model_signature(category: str | None, name: str | None) -> tuple[str, str]:
    """Build a model-level deduplication key ignoring generic category/connection words."""
    cat_key = normalize_text(category)
    tokens = [tok for tok in clean_product_name(name).split() if tok not in _CONN_NOISE_TOKENS]
    return cat_key, " ".join(tokens)


def core_model_name(name: str | None) -> str:
    """Strip category/connection boilerplate to keep brand and model terms for scoring."""
    normalized = normalize_text(name)
    if not normalized:
        return ""
    stripped = _BOILERPLATE_RE.sub(" ", normalized)
    stripped = _CORE_CATEGORY_PHRASES_RE.sub(" ", stripped)
    cleaned = _NON_ALNUM_RE.sub(" ", stripped.replace("_", " "))
    return _WHITESPACE_RE.sub(" ", cleaned).strip()


def _parse_numeric_values(pattern: re.Pattern[str], text: str) -> set[float]:
    values: set[float] = set()
    for raw in pattern.findall(text):
        is_thousands = bool(re.fullmatch(r"\d+[.,]\d{3}", raw))
        normalized = (
            raw.replace(".", "").replace(",", "")
            if is_thousands
            else raw.replace(",", ".")
        )
        try:
            values.add(float(normalized))
        except ValueError:
            continue
    return values


def _extract_version_numbers(name: str | None) -> set[int]:
    """Extract standalone version numbers (1..30) while ignoring spec units and years."""
    normalized = normalize_text(name)
    if not normalized:
        return set()
    without_specs = _STRIP_NUMERIC_CONTEXT_RE.sub(" ", normalized)
    without_specs = _BOILERPLATE_RE.sub(" ", without_specs)
    nums: set[int] = set()
    for match in re.findall(r"(?<![a-z0-9])\d{1,2}(?![a-z0-9])", without_specs):
        val = int(match)
        if 1 <= val <= 30:
            nums.add(val)
    for suffixed in re.findall(r"(?<![a-z0-9])([1-9])s(?![a-z0-9])", without_specs):
        nums.add(int(suffixed))
    for roman in re.findall(r"\b(ii|iii|iv)\b", without_specs):
        nums.add({"ii": 2, "iii": 3, "iv": 4}[roman])
    return nums


def version_and_variant_compatible(name_a: str | None, name_b: str | None) -> bool:
    """Reject pairs whose version numbers or explicit model qualifiers (v2/lite/pro) conflict."""
    nums_a = _extract_version_numbers(name_a)
    nums_b = _extract_version_numbers(name_b)
    if nums_a and nums_b and not (nums_a & nums_b):
        return False

    tokens_a = set(clean_product_name(name_a).split())
    tokens_b = set(clean_product_name(name_b).split())
    qual_a = tokens_a & _VERSION_QUALIFIERS
    qual_b = tokens_b & _VERSION_QUALIFIERS
    if qual_a != qual_b:
        return False
    return True


def specs_compatible(category: str | None, name_a: str | None, name_b: str | None) -> bool:
    """Validate category-specific hardware specs such as mAh/W and headphone form factor."""
    cat = normalize_text(category)
    text_a = normalize_text(name_a)
    text_b = normalize_text(name_b)

    if cat == "power_bank":
        mah_a = _parse_numeric_values(_MAH_RE, text_a)
        mah_b = _parse_numeric_values(_MAH_RE, text_b)
        if mah_a and mah_b and not (mah_a & mah_b):
            return False

        watt_a = _parse_numeric_values(_WATT_RE, text_a)
        watt_b = _parse_numeric_values(_WATT_RE, text_b)
        if watt_a and watt_b:
            best_ratio = max(
                min(wa, wb) / max(wa, wb)
                for wa in watt_a
                for wb in watt_b
                if max(wa, wb) > 0
            )
            if best_ratio < 0.8:
                return False

        if bool(_WIRELESS_PB_RE.search(text_a)) != bool(_WIRELESS_PB_RE.search(text_b)):
            return False

    if cat == "wireless_earbuds":
        over_a, in_a = bool(_OVER_EAR_RE.search(text_a)), bool(_IN_EAR_RE.search(text_a))
        over_b, in_b = bool(_OVER_EAR_RE.search(text_b)), bool(_IN_EAR_RE.search(text_b))
        if (over_a and in_b and not over_b) or (over_b and in_a and not over_a):
            return False

    return True


def normalize_brand_tokens(brand: str | None) -> set[str]:
    """Extract comparable brand tokens, returning empty set for missing/generic brands."""
    normalized = normalize_text(brand)
    if normalized in _PLACEHOLDER_BRANDS:
        return set()
    tokens = {
        tok
        for tok in _WHITESPACE_RE.sub(" ", _NON_ALNUM_RE.sub(" ", normalized)).split()
        if tok not in _GENERIC_BRAND_TOKENS
    }
    return tokens


def brands_compatible(brand_a: str | None, brand_b: str | None) -> bool:
    """Return True unless both products declare distinct non-overlapping brands."""
    tokens_a = normalize_brand_tokens(brand_a)
    tokens_b = normalize_brand_tokens(brand_b)
    if not tokens_a or not tokens_b:
        return True
    return bool(tokens_a & tokens_b)


def extract_model_tokens(name: str | None) -> set[str]:
    """Extract alphanumeric model codes including collapsed hyphen forms (WF-C510 -> wfc510)."""
    normalized = normalize_text(name)
    if not normalized:
        return set()

    without_boilerplate = _BOILERPLATE_RE.sub(" ", normalized)
    collapsed_hyphen_tokens: set[str] = set()
    for hyphenated in _HYPHEN_TOKEN_RE.findall(without_boilerplate):
        collapsed = hyphenated.replace("-", "")
        if _MODEL_TOKEN_RE.fullmatch(collapsed) and not _SPEC_TOKEN_RE.fullmatch(collapsed):
            collapsed_hyphen_tokens.add(collapsed)

    cleaned = clean_product_name(name)
    spaced_tokens = {
        tok
        for tok in _MODEL_TOKEN_RE.findall(cleaned)
        if not _SPEC_TOKEN_RE.fullmatch(tok)
    }
    return spaced_tokens | collapsed_hyphen_tokens


def model_codes_compatible(name_a: str | None, name_b: str | None) -> bool:
    """Reject pairs when both sides contain alphanumeric model codes with zero overlap."""
    codes_a = extract_model_tokens(name_a)
    codes_b = extract_model_tokens(name_b)
    if not codes_a or not codes_b:
        return True
    return bool(codes_a & codes_b)


def has_negative_keyword(
    name: str | None,
    keywords: Iterable[str] = NEGATIVE_KEYWORDS,
) -> bool:
    """Return True if the product name indicates an excluded accessory or used item."""
    lowered = normalize_text(name)
    if not lowered:
        return True

    sanitized = _FEATURE_PHRASES_RE.sub(" ", lowered)
    sanitized = _WHITESPACE_RE.sub(" ", sanitized).strip()

    is_main_keyboard = bool(_MAIN_KEYBOARD_KEYCAP_RE.match(sanitized)) and "giả cơ" not in sanitized
    for keyword in keywords:
        if keyword == "keycap" and is_main_keyboard:
            continue
        if re.search(rf"(?<![^\W_]){re.escape(keyword)}(?![^\W_])", sanitized):
            return True
    return False


def passes_negative_filter(
    name: str | None,
    keywords: Iterable[str] = NEGATIVE_KEYWORDS,
) -> bool:
    """Layer 1 gate: keep only products without negative keywords."""
    return not has_negative_keyword(name, keywords=keywords)


def compute_price_ratio(price_a: float | int, price_b: float | int) -> float:
    """Compute min(a, b) / max(a, b) for positive prices, or 0.0 if invalid."""
    if price_a is None or price_b is None:
        return 0.0
    if pd.isna(price_a) or pd.isna(price_b):
        return 0.0
    if price_a <= 0 or price_b <= 0:
        return 0.0
    return float(min(price_a, price_b)) / float(max(price_a, price_b))


def passes_price_sanity_gate(
    price_tiki: float | int,
    price_retail: float | int,
    min_ratio: float = PRICE_RATIO_THRESHOLD,
) -> bool:
    """Layer 2 price gate: reject pairs whose min/max price ratio is below threshold."""
    return compute_price_ratio(price_tiki, price_retail) >= min_ratio


def passes_category_and_price_gate(
    tiki_category: str | None,
    retail_category: str | None,
    price_tiki: float | int,
    price_retail: float | int,
    min_ratio: float = PRICE_RATIO_THRESHOLD,
) -> bool:
    """Layer 2 gate: require identical category and valid price ratio."""
    cat_tiki = normalize_text(tiki_category)
    cat_retail = normalize_text(retail_category)
    if not cat_tiki or cat_tiki != cat_retail:
        return False
    return passes_price_sanity_gate(price_tiki, price_retail, min_ratio=min_ratio)


def resolve_latest_parquet(patterns: str | Iterable[str]) -> Path:
    """Resolve the newest matching Parquet file by sorted path (latest crawl_date)."""
    pattern_list = [patterns] if isinstance(patterns, str) else list(patterns)
    matches: list[str] = []
    for pattern in pattern_list:
        matches.extend(glob.glob(pattern))
    if not matches:
        raise FileNotFoundError(
            f"No Bronze Parquet files found matching: {', '.join(pattern_list)}"
        )
    return Path(sorted(set(matches))[-1])


def read_bronze_parquet(path: Path | str) -> pd.DataFrame:
    """Read a Bronze Parquet file with PyArrow ParquetFile to avoid ArrowTypeError."""
    file_path = Path(path)
    if not file_path.exists():
        raise FileNotFoundError(f"Parquet file not found: {file_path}")
    return pq.ParquetFile(file_path).read().to_pandas()


def prepare_tiki_products(tiki_df: pd.DataFrame) -> pd.DataFrame:
    """Deduplicate Tiki offers by product_id (never spid) and keep required columns."""
    required = {"product_id", "name", "category", "price"}
    missing = required - set(tiki_df.columns)
    if missing:
        raise ValueError(f"Tiki DataFrame missing required columns: {sorted(missing)}")

    df = tiki_df.copy()
    if "brand_name" not in df.columns:
        df["brand_name"] = None

    df = df.dropna(subset=["product_id", "name", "category", "price"])
    df = df[df["price"] > 0].copy()
    df["product_id"] = df["product_id"].astype("int64").astype(str)
    df["category"] = df["category"].astype(str).str.strip().str.lower()
    df = df.sort_values(["product_id", "price"], ascending=[True, True])
    df = df.drop_duplicates(subset=["product_id"], keep="first").reset_index(drop=True)
    return df


def prepare_retail_products(
    retail_df: pd.DataFrame,
    retail_source: str | None = None,
) -> pd.DataFrame:
    """Filter retail records (or keep all sources when None) and deduplicate by SKU."""
    required = {"retail_sku", "product_name", "category", "sale_price"}
    missing = required - set(retail_df.columns)
    if missing:
        raise ValueError(f"Retail DataFrame missing required columns: {sorted(missing)}")

    df = retail_df.copy()
    if "retail_source" not in df.columns:
        df["retail_source"] = retail_source or "cellphones"
    if "brand_name" not in df.columns:
        df["brand_name"] = None

    df["retail_source"] = df["retail_source"].astype(str).str.strip().str.lower()
    if retail_source:
        target_source = retail_source.strip().lower()
        df = df[df["retail_source"] == target_source].copy()

    df = df.dropna(subset=["retail_sku", "product_name", "category", "sale_price"])
    df = df[df["sale_price"] > 0].copy()
    df["retail_sku"] = df["retail_sku"].astype(str).str.strip()
    df["category"] = df["category"].astype(str).str.strip().str.lower()
    df = df.drop_duplicates(
        subset=["retail_source", "retail_sku"],
        keep="first",
    ).reset_index(drop=True)
    return df


def _collect_borderline_candidates(
    tiki_by_cat: dict[str, list[dict[str, object]]],
    retail_clean: pd.DataFrame,
    *,
    used_tiki_per_source: set[tuple[str, str]],
    used_retail_skus: set[str],
    used_model_per_source: set[tuple[str, tuple[str, str]]],
    min_price_ratio: float,
    min_fuzzy_score: float,
    enforce_brand_match: bool,
    enforce_model_code_match: bool,
    max_borderline: int,
) -> list[dict[str, object]]:
    """Collect spec-compliant near-miss candidates (approved=0) that missed core_score."""
    if max_borderline <= 0:
        return []

    raw_borderline: list[dict[str, object]] = []
    for retail_row in retail_clean.to_dict("records"):
        src = str(retail_row["retail_source"])
        sku = str(retail_row["retail_sku"])
        if f"{src}:{sku}" in used_retail_skus:
            continue

        category = str(retail_row["category"])
        tiki_pool = tiki_by_cat.get(category)
        if not tiki_pool or not retail_row["_clean_name"]:
            continue

        model_key = canonical_model_signature(category, str(retail_row["product_name"]))
        if model_key[1] and (src, model_key) in used_model_per_source:
            continue

        for tiki_row in tiki_pool:
            tiki_id = str(tiki_row["product_id"])
            if (src, tiki_id) in used_tiki_per_source or not tiki_row["_clean_name"]:
                continue
            if enforce_brand_match and not brands_compatible(
                tiki_row.get("brand_name"),
                retail_row.get("brand_name"),
            ):
                continue

            price_ratio = compute_price_ratio(tiki_row["price"], retail_row["sale_price"])
            if price_ratio < min_price_ratio:
                continue
            if not specs_compatible(category, tiki_row["name"], retail_row["product_name"]):
                continue

            score = float(
                fuzz.token_set_ratio(tiki_row["_clean_name"], retail_row["_clean_name"])
            )
            if score < min_fuzzy_score:
                continue

            core_tiki = str(tiki_row["_core_name"])
            core_retail = str(retail_row["_core_name"])
            core_score = (
                float(fuzz.token_set_ratio(core_tiki, core_retail))
                if (core_tiki and core_retail)
                else 0.0
            )
            if core_score < BORDERLINE_CORE_FLOOR:
                continue

            mc_ok = not enforce_model_code_match or model_codes_compatible(
                tiki_row["name"], retail_row["product_name"]
            )
            ver_ok = not enforce_model_code_match or version_and_variant_compatible(
                tiki_row["name"], retail_row["product_name"]
            )
            if not mc_ok or not ver_ok:
                continue

            sort_score = float(
                fuzz.token_sort_ratio(tiki_row["_clean_name"], retail_row["_clean_name"])
            )
            rank_score = (
                score * 0.45
                + core_score * 0.25
                + sort_score * 0.15
                + (price_ratio * 100.0) * 0.15
            )
            raw_borderline.append(
                {
                    "approved": 0,
                    "canonical_product_id": "",
                    "category": category,
                    "match_confidence": round(score / 100.0, 4),
                    "fuzzy_score": round(score, 2),
                    "_rank": rank_score,
                    "price_ratio": round(price_ratio, 4),
                    "tiki_product_id": tiki_id,
                    "tiki_name": str(tiki_row["name"]),
                    "tiki_brand": tiki_row.get("brand_name"),
                    "tiki_price": int(tiki_row["price"]),
                    "retail_source": src,
                    "retail_sku": sku,
                    "retail_name": str(retail_row["product_name"]),
                    "retail_brand": retail_row.get("brand_name"),
                    "retail_price": int(retail_row["sale_price"]),
                    "canonical_name": str(retail_row["product_name"]),
                }
            )

    raw_borderline.sort(key=lambda item: item["_rank"], reverse=True)

    selected: list[dict[str, object]] = []
    seen_tiki = set(used_tiki_per_source)
    seen_sku = set(used_retail_skus)
    seen_model = set(used_model_per_source)
    for item in raw_borderline:
        src = str(item["retail_source"])
        tiki_id = str(item["tiki_product_id"])
        retail_key = f"{src}:{item['retail_sku']}"
        model_key = canonical_model_signature(
            str(item["category"]), str(item["canonical_name"])
        )
        if (src, tiki_id) in seen_tiki or retail_key in seen_sku:
            continue
        if model_key[1] and (src, model_key) in seen_model:
            continue
        seen_tiki.add((src, tiki_id))
        seen_sku.add(retail_key)
        if model_key[1]:
            seen_model.add((src, model_key))
        selected.append(item)
        if len(selected) >= max_borderline:
            break
    return selected


def find_match_candidates(
    tiki_df: pd.DataFrame,
    retail_df: pd.DataFrame,
    *,
    retail_source: str | None = None,
    min_price_ratio: float = PRICE_RATIO_THRESHOLD,
    min_fuzzy_score: float = FUZZY_SCORE_THRESHOLD,
    enforce_brand_match: bool = True,
    enforce_model_code_match: bool = True,
    one_to_one: bool = True,
    max_borderline: int = DEFAULT_MAX_BORDERLINE,
) -> pd.DataFrame:
    """Run the 3-layer SKU matching filter and return candidate pairs for manual review."""
    tiki_clean = prepare_tiki_products(tiki_df)
    retail_clean = prepare_retail_products(retail_df, retail_source=retail_source)

    tiki_clean = tiki_clean[
        tiki_clean["name"].map(passes_negative_filter)
    ].reset_index(drop=True)
    retail_clean = retail_clean[
        retail_clean["product_name"].map(passes_negative_filter)
    ].reset_index(drop=True)

    tiki_clean["_clean_name"] = tiki_clean["name"].map(clean_product_name)
    retail_clean["_clean_name"] = retail_clean["product_name"].map(clean_product_name)
    tiki_clean["_core_name"] = tiki_clean["name"].map(core_model_name)
    retail_clean["_core_name"] = retail_clean["product_name"].map(core_model_name)

    tiki_by_cat = {
        cat: group.to_dict("records")
        for cat, group in tiki_clean.groupby("category", sort=False)
    }

    raw_matches: list[dict[str, object]] = []
    for retail_row in retail_clean.to_dict("records"):
        category = str(retail_row["category"])
        tiki_pool = tiki_by_cat.get(category)
        if not tiki_pool or not retail_row["_clean_name"]:
            continue

        for tiki_row in tiki_pool:
            if not tiki_row["_clean_name"]:
                continue
            if not passes_category_and_price_gate(
                tiki_row["category"],
                retail_row["category"],
                tiki_row["price"],
                retail_row["sale_price"],
                min_ratio=min_price_ratio,
            ):
                continue
            if enforce_brand_match and not brands_compatible(
                tiki_row.get("brand_name"),
                retail_row.get("brand_name"),
            ):
                continue
            if enforce_model_code_match and not model_codes_compatible(
                tiki_row["name"],
                retail_row["product_name"],
            ):
                continue
            if enforce_model_code_match and not version_and_variant_compatible(
                tiki_row["name"],
                retail_row["product_name"],
            ):
                continue
            if not specs_compatible(
                category,
                tiki_row["name"],
                retail_row["product_name"],
            ):
                continue

            score = float(
                fuzz.token_set_ratio(
                    tiki_row["_clean_name"],
                    retail_row["_clean_name"],
                )
            )
            if score < min_fuzzy_score:
                continue

            core_tiki = str(tiki_row["_core_name"])
            core_retail = str(retail_row["_core_name"])
            if core_tiki and core_retail:
                core_score = float(fuzz.token_set_ratio(core_tiki, core_retail))
                if core_score < min_fuzzy_score:
                    continue

            sort_score = float(
                fuzz.token_sort_ratio(
                    tiki_row["_clean_name"],
                    retail_row["_clean_name"],
                )
            )
            price_ratio = compute_price_ratio(
                tiki_row["price"],
                retail_row["sale_price"],
            )
            raw_matches.append(
                {
                    "approved": 1,
                    "canonical_product_id": "",
                    "category": category,
                    "match_confidence": round(score / 100.0, 4),
                    "fuzzy_score": round(score, 2),
                    "_sort_score": round(sort_score, 2),
                    "price_ratio": round(price_ratio, 4),
                    "tiki_product_id": str(tiki_row["product_id"]),
                    "tiki_name": str(tiki_row["name"]),
                    "tiki_brand": tiki_row.get("brand_name"),
                    "tiki_price": int(tiki_row["price"]),
                    "retail_source": str(retail_row["retail_source"]),
                    "retail_sku": str(retail_row["retail_sku"]),
                    "retail_name": str(retail_row["product_name"]),
                    "retail_brand": retail_row.get("brand_name"),
                    "retail_price": int(retail_row["sale_price"]),
                    "canonical_name": str(retail_row["product_name"]),
                }
            )

    if raw_matches:
        raw_matches.sort(
            key=lambda item: (item["fuzzy_score"], item["_sort_score"], item["price_ratio"]),
            reverse=True,
        )

    if one_to_one:
        matched: list[dict[str, object]] = []
        used_tiki_per_source: set[tuple[str, str]] = set()
        used_retail_skus: set[str] = set()
        for item in raw_matches:
            src = str(item["retail_source"])
            tiki_id = str(item["tiki_product_id"])
            retail_key = f"{src}:{item['retail_sku']}"
            if (src, tiki_id) in used_tiki_per_source or retail_key in used_retail_skus:
                continue
            used_tiki_per_source.add((src, tiki_id))
            used_retail_skus.add(retail_key)
            matched.append(item)

        selected: list[dict[str, object]] = []
        used_model_per_source: set[tuple[str, tuple[str, str]]] = set()
        for item in matched:
            src = str(item["retail_source"])
            model_key = canonical_model_signature(
                str(item["category"]),
                str(item["canonical_name"]),
            )
            if model_key[1] and (src, model_key) in used_model_per_source:
                continue
            if model_key[1]:
                used_model_per_source.add((src, model_key))
            selected.append(item)

        borderline = _collect_borderline_candidates(
            tiki_by_cat,
            retail_clean,
            used_tiki_per_source=used_tiki_per_source,
            used_retail_skus=used_retail_skus,
            used_model_per_source=used_model_per_source,
            min_price_ratio=min_price_ratio,
            min_fuzzy_score=min_fuzzy_score,
            enforce_brand_match=enforce_brand_match,
            enforce_model_code_match=enforce_model_code_match,
            max_borderline=max_borderline,
        )
    else:
        selected = raw_matches
        borderline = []

    if not selected and not borderline:
        return pd.DataFrame(columns=CANDIDATE_COLUMNS)

    tiki_to_canonical: dict[str, str] = {}
    frames_to_concat: list[pd.DataFrame] = []

    if selected:
        approved_df = pd.DataFrame(selected).sort_values(
            ["category", "fuzzy_score", "price_ratio", "retail_source"],
            ascending=[True, False, False, True],
        ).reset_index(drop=True)
        approved_cids: list[str] = []
        for tiki_id in approved_df["tiki_product_id"].astype(str):
            if tiki_id not in tiki_to_canonical:
                tiki_to_canonical[tiki_id] = f"CP_{len(tiki_to_canonical) + 1:04d}"
            approved_cids.append(tiki_to_canonical[tiki_id])
        approved_df["canonical_product_id"] = approved_cids
        approved_df = approved_df.sort_values(
            ["canonical_product_id", "retail_source"],
            ascending=[True, True],
        ).reset_index(drop=True)
        frames_to_concat.append(approved_df[CANDIDATE_COLUMNS])

    if borderline:
        review_df = pd.DataFrame(borderline).sort_values(
            ["_rank", "fuzzy_score", "price_ratio"],
            ascending=[False, False, False],
        ).reset_index(drop=True)
        review_cids: list[str] = []
        for tiki_id in review_df["tiki_product_id"].astype(str):
            if tiki_id not in tiki_to_canonical:
                tiki_to_canonical[tiki_id] = f"CP_{len(tiki_to_canonical) + 1:04d}"
            review_cids.append(tiki_to_canonical[tiki_id])
        review_df["canonical_product_id"] = review_cids
        frames_to_concat.append(review_df[CANDIDATE_COLUMNS])

    combined = pd.concat(frames_to_concat, ignore_index=True)
    return combined[CANDIDATE_COLUMNS]


def export_dim_product_mapping(
    candidates_df: pd.DataFrame,
    output_path: Path | str = DEFAULT_MAPPING_PATH,
    *,
    verified_by: str = "TV2",
) -> pd.DataFrame:
    """Export approved candidate pairs to the 8-column UTF-8 dim_product_mapping.csv."""
    df = candidates_df.copy()
    if "approved" in df.columns:
        df = df[df["approved"].astype(str).str.strip().isin({"1", "true", "True", "yes", "y"})]

    mapping_rows: list[dict[str, object]] = []
    emitted_keys: set[tuple[str, str]] = set()
    for idx, row in enumerate(df.to_dict("records"), start=1):
        canonical_id = str(row.get("canonical_product_id") or "").strip() or f"CP_{idx:04d}"
        canonical_name = str(
            row.get("canonical_name") or row.get("retail_name") or row.get("tiki_name")
        ).strip()
        category = str(row["category"]).strip().lower()
        brand = row.get("retail_brand") or row.get("tiki_brand")
        brand_name = None if pd.isna(brand) or not str(brand).strip() else str(brand).strip()
        confidence = round(float(row["match_confidence"]), 4)
        retail_source = str(row.get("retail_source") or "cellphones").strip().lower()

        if (canonical_id, "tiki") not in emitted_keys:
            emitted_keys.add((canonical_id, "tiki"))
            mapping_rows.append(
                {
                    "canonical_product_id": canonical_id,
                    "source": "tiki",
                    "platform_product_id": str(row["tiki_product_id"]).strip(),
                    "canonical_name": canonical_name,
                    "category": category,
                    "brand_name": brand_name,
                    "match_confidence": confidence,
                    "verified_by": verified_by,
                }
            )
        if (canonical_id, retail_source) not in emitted_keys:
            emitted_keys.add((canonical_id, retail_source))
            mapping_rows.append(
                {
                    "canonical_product_id": canonical_id,
                    "source": retail_source,
                    "platform_product_id": str(row["retail_sku"]).strip(),
                    "canonical_name": canonical_name,
                    "category": category,
                    "brand_name": brand_name,
                    "match_confidence": confidence,
                    "verified_by": verified_by,
                }
            )

    mapping_df = pd.DataFrame(mapping_rows, columns=MAPPING_COLUMNS)
    out_path = Path(output_path)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    mapping_df.to_csv(out_path, index=False, encoding="utf-8")
    unique_products = mapping_df["canonical_product_id"].nunique() if not mapping_df.empty else 0
    logger.info(
        "Saved %s mapping rows (%s canonical products) to %s",
        len(mapping_df),
        unique_products,
        out_path,
    )
    return mapping_df


def run_matcher(
    *,
    tiki_parquet: Path | None = None,
    retail_parquet: Path | None = None,
    retail_source: str | None = None,
    candidates_out: Path = DEFAULT_CANDIDATES_PATH,
    min_price_ratio: float = PRICE_RATIO_THRESHOLD,
    min_fuzzy_score: float = FUZZY_SCORE_THRESHOLD,
    max_borderline: int = DEFAULT_MAX_BORDERLINE,
) -> pd.DataFrame:
    """Load latest Bronze Parquet files, generate review candidates, and save CSV."""
    tiki_path = tiki_parquet or resolve_latest_parquet(DEFAULT_TIKI_GLOB)
    retail_path = retail_parquet or resolve_latest_parquet(DEFAULT_RETAIL_GLOBS)

    logger.info("Reading Tiki Bronze Parquet: %s", tiki_path)
    logger.info("Reading Retail Bronze Parquet: %s", retail_path)

    tiki_df = read_bronze_parquet(tiki_path)
    retail_df = read_bronze_parquet(retail_path)

    candidates_df = find_match_candidates(
        tiki_df=tiki_df,
        retail_df=retail_df,
        retail_source=retail_source,
        min_price_ratio=min_price_ratio,
        min_fuzzy_score=min_fuzzy_score,
        max_borderline=max_borderline,
    )

    candidates_out.parent.mkdir(parents=True, exist_ok=True)
    candidates_df.to_csv(candidates_out, index=False, encoding="utf-8-sig")
    approved_count = int((candidates_df["approved"] == 1).sum()) if not candidates_df.empty else 0
    review_count = int((candidates_df["approved"] == 0).sum()) if not candidates_df.empty else 0
    logger.info(
        "Generated %s candidates (approved=1: %s, review=0: %s): %s",
        len(candidates_df),
        approved_count,
        review_count,
        candidates_out,
    )
    return candidates_df

def main() -> None:
    parser = argparse.ArgumentParser(
        description="3-layer SKU matcher between Tiki and CellphoneS Bronze Parquet.",
    )
    parser.add_argument(
        "--tiki-parquet",
        type=Path,
        default=None,
        help="Path to Tiki Bronze products.parquet (defaults to latest partition).",
    )
    parser.add_argument(
        "--retail-parquet",
        type=Path,
        default=None,
        help="Path to Retail Bronze parquet (defaults to latest partition).",
    )
    parser.add_argument(
        "--retail-source",
        default=None,
        help="Optional retail_source filter (e.g. 'cellphones' or 'fptshop'); omit for all.",
    )
    parser.add_argument(
        "--candidates-out",
        type=Path,
        default=DEFAULT_CANDIDATES_PATH,
        help="Output CSV path for manual review candidates.",
    )
    parser.add_argument(
        "--finalize-from",
        type=Path,
        default=None,
        help="Reviewed candidates CSV to export into dim_product_mapping.csv.",
    )
    parser.add_argument(
        "--mapping-out",
        type=Path,
        default=DEFAULT_MAPPING_PATH,
        help="Output path for finalized dim_product_mapping.csv.",
    )
    parser.add_argument(
        "--verified-by",
        default="TV2",
        help="Verifier tag recorded in dim_product_mapping.csv.",
    )
    parser.add_argument(
        "--min-price-ratio",
        type=float,
        default=PRICE_RATIO_THRESHOLD,
    )
    parser.add_argument(
        "--min-fuzzy-score",
        type=float,
        default=FUZZY_SCORE_THRESHOLD,
    )
    parser.add_argument(
        "--max-borderline",
        type=int,
        default=DEFAULT_MAX_BORDERLINE,
        help="Max near-miss candidates appended with approved=0 for manual review (default: 60).",
    )

    args = parser.parse_args()

    if args.finalize_from is not None:
        reviewed_df = pd.read_csv(args.finalize_from, encoding="utf-8-sig")
        export_dim_product_mapping(
            reviewed_df,
            output_path=args.mapping_out,
            verified_by=args.verified_by,
        )
        return

    run_matcher(
        tiki_parquet=args.tiki_parquet,
        retail_parquet=args.retail_parquet,
        retail_source=args.retail_source,
        candidates_out=args.candidates_out,
        min_price_ratio=args.min_price_ratio,
        min_fuzzy_score=args.min_fuzzy_score,
        max_borderline=args.max_borderline,
    )


if __name__ == "__main__":
    main()
