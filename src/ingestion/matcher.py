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
    """Extract alphanumeric model codes (e.g. wf-c510 -> wfc510, a1664, g512)."""
    normalized = clean_product_name(name)
    if not normalized:
        return set()
    # Check both spaced tokens and hyphen/space-collapsed pairs like "wf c510" -> "c510".
    tokens = set(_MODEL_TOKEN_RE.findall(normalized))
    return {tok for tok in tokens if not _SPEC_TOKEN_RE.fullmatch(tok)}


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
    """Return True if the product name contains any excluded accessory/used keyword."""
    lowered = normalize_text(name)
    if not lowered:
        return True
    return any(keyword in lowered for keyword in keywords)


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
    retail_source: str | None = "cellphones",
) -> pd.DataFrame:
    """Filter retail records (default cellphones) and deduplicate by retail_sku."""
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


def find_match_candidates(
    tiki_df: pd.DataFrame,
    retail_df: pd.DataFrame,
    *,
    retail_source: str | None = "cellphones",
    min_price_ratio: float = PRICE_RATIO_THRESHOLD,
    min_fuzzy_score: float = FUZZY_SCORE_THRESHOLD,
    enforce_brand_match: bool = True,
    enforce_model_code_match: bool = True,
    one_to_one: bool = True,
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

            score = float(
                fuzz.token_set_ratio(
                    tiki_row["_clean_name"],
                    retail_row["_clean_name"],
                )
            )
            if score < min_fuzzy_score:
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

    if not raw_matches:
        return pd.DataFrame(columns=CANDIDATE_COLUMNS)

    raw_matches.sort(
        key=lambda item: (item["fuzzy_score"], item["_sort_score"], item["price_ratio"]),
        reverse=True,
    )

    if one_to_one:
        selected: list[dict[str, object]] = []
        used_tiki_ids: set[str] = set()
        used_retail_skus: set[str] = set()
        for item in raw_matches:
            tiki_id = str(item["tiki_product_id"])
            retail_key = f"{item['retail_source']}:{item['retail_sku']}"
            if tiki_id in used_tiki_ids or retail_key in used_retail_skus:
                continue
            used_tiki_ids.add(tiki_id)
            used_retail_skus.add(retail_key)
            selected.append(item)
    else:
        selected = raw_matches

    candidates_df = pd.DataFrame(selected)
    candidates_df = candidates_df.sort_values(
        ["category", "fuzzy_score", "price_ratio"],
        ascending=[True, False, False],
    ).reset_index(drop=True)
    candidates_df["canonical_product_id"] = [
        f"CP_{idx:04d}" for idx in range(1, len(candidates_df) + 1)
    ]
    return candidates_df[CANDIDATE_COLUMNS]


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
    logger.info(
        "Saved %s mapping rows (%s pairs) to %s",
        len(mapping_df),
        len(mapping_df) // 2,
        out_path,
    )
    return mapping_df


def run_matcher(
    *,
    tiki_parquet: Path | None = None,
    retail_parquet: Path | None = None,
    retail_source: str = "cellphones",
    candidates_out: Path = DEFAULT_CANDIDATES_PATH,
    min_price_ratio: float = PRICE_RATIO_THRESHOLD,
    min_fuzzy_score: float = FUZZY_SCORE_THRESHOLD,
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
    )

    candidates_out.parent.mkdir(parents=True, exist_ok=True)
    candidates_df.to_csv(candidates_out, index=False, encoding="utf-8-sig")
    logger.info(
        "Generated %s match candidates for manual review: %s",
        len(candidates_df),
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
        default="cellphones",
        help="Retail source to match against Tiki (default: cellphones).",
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
    )


if __name__ == "__main__":
    main()
