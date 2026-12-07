"""Orchestrate CellphoneS and FPT Shop extractors and export combined Bronze outputs."""

import argparse
import json
import logging
import subprocess
import sys
import tempfile
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import pandas as pd

try:
    from src.ingestion.schemas import OUTPUT_FIELDS as _SCHEMA_FIELDS  # pragma: no cover
except Exception:
    _SCHEMA_FIELDS = None

OUTPUT_FIELDS = _SCHEMA_FIELDS or [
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

SCRIPT_DIR = Path(__file__).resolve().parent
DEFAULT_OUTPUT_DIR = Path("data/bronze/retail")
DEFAULT_DEBUG_DIR = Path("data/debug/retail_extractor")
DEFAULT_TIMEZONE = ZoneInfo("Asia/Ho_Chi_Minh")
MIN_PRODUCTS_PER_CATEGORY = 5

SOURCE_SPECS = {
    "cellphones": {
        "script": SCRIPT_DIR / "cellphones_extractor.py",
        "product_prefix": "cellphones_products",
        "quality_prefix": "cellphones_quality",
        "supports_workers": False,
    },
    "fpt": {
        "script": SCRIPT_DIR / "fpt_extractor.py",
        "product_prefix": "fpt_shop_products",
        "quality_prefix": "fpt_shop_quality",
        "supports_workers": True,
    },
}

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
)
logger = logging.getLogger("retail_extractor")


def get_crawl_date():
    return datetime.now(DEFAULT_TIMEZONE).date().isoformat()


def build_source_command(
    source,
    spec,
    source_output_dir,
    limit_per_category,
    delay,
    workers,
    min_products_per_category,
    debug_dir,
    allow_partial,
):
    cmd = [
        sys.executable,
        str(spec["script"]),
        "--limit-per-category",
        str(limit_per_category),
        "--delay",
        str(delay),
        "--output-dir",
        str(source_output_dir),
        "--format",
        "parquet",
        "--min-products-per-category",
        str(min_products_per_category),
        "--debug-dir",
        str(debug_dir / source),
    ]
    if spec["supports_workers"]:
        cmd.extend(["--workers", str(workers)])
    if allow_partial:
        cmd.append("--allow-partial")
    return cmd


def find_source_parquet(source_output_dir, product_prefix, date_tag, allow_partial):
    full_path = source_output_dir / f"{product_prefix}_{date_tag}.parquet"
    if full_path.exists():
        return full_path, False

    if allow_partial:
        partial_path = source_output_dir / f"{product_prefix}_{date_tag}_partial.parquet"
        if partial_path.exists():
            return partial_path, True

    return None, False


def read_quality_report(source_output_dir, quality_prefix, date_tag):
    quality_path = source_output_dir / f"{quality_prefix}_{date_tag}.json"
    if not quality_path.exists():
        return None
    try:
        return json.loads(quality_path.read_text(encoding="utf-8"))
    except Exception as exc:
        logger.warning("Could not parse quality report %s: %s", quality_path, exc)
        return None


def save_combined_data(df, partition_dir, output_format, partial=False):
    partition_dir.mkdir(parents=True, exist_ok=True)

    if df.empty:
        logger.warning("No valid records across sources. No combined output created.")
        return []

    suffix = "_partial" if partial else ""
    base_name = f"retail_product{suffix}"
    written_files = []

    if output_format in ("csv", "all"):
        csv_path = partition_dir / f"{base_name}.csv"
        temp_path = csv_path.with_suffix(".csv.tmp")
        df.to_csv(temp_path, index=False, encoding="utf-8-sig")
        temp_path.replace(csv_path)
        logger.info("Combined CSV saved: %s", csv_path)
        written_files.append(str(csv_path))

    if output_format in ("json", "all"):
        json_path = partition_dir / f"{base_name}.json"
        temp_path = json_path.with_suffix(".json.tmp")
        records = json.loads(df.to_json(orient="records", force_ascii=False))
        temp_path.write_text(
            json.dumps(records, ensure_ascii=False, indent=2),
            encoding="utf-8",
        )
        temp_path.replace(json_path)
        logger.info("Combined JSON saved: %s", json_path)
        written_files.append(str(json_path))

    if output_format in ("parquet", "all"):
        parquet_path = partition_dir / f"{base_name}.parquet"
        temp_path = parquet_path.with_suffix(".parquet.tmp")
        df.to_parquet(
            temp_path,
            index=False,
            engine="pyarrow",
            compression="snappy",
        )
        temp_path.replace(parquet_path)
        logger.info("Combined Parquet saved: %s", parquet_path)
        written_files.append(str(parquet_path))

    return written_files


def run_retail_extractor(
    sources=("cellphones", "fpt"),
    limit_per_category=0,
    delay=1.5,
    workers=4,
    output_dir=DEFAULT_OUTPUT_DIR,
    output_format="all",
    min_products_per_category=MIN_PRODUCTS_PER_CATEGORY,
    debug_dir=DEFAULT_DEBUG_DIR,
    allow_partial=False,
    keep_source_outputs=False,
):
    date_tag = get_crawl_date()
    output_dir = Path(output_dir)
    partition_dir = output_dir / f"crawl_date={date_tag}"
    debug_dir = Path(debug_dir)

    frames = []
    source_summaries = {}
    any_partial = False
    all_passed = True

    def execute_in_dir(staging_dir):
        nonlocal any_partial, all_passed
        for source in sources:
            spec = SOURCE_SPECS[source]
            if not spec["script"].exists():
                raise FileNotFoundError(f"Extractor script not found: {spec['script']}")

            logger.info("=" * 60)
            logger.info("Running source extractor: %s", source)
            cmd = build_source_command(
                source=source,
                spec=spec,
                source_output_dir=staging_dir,
                limit_per_category=limit_per_category,
                delay=delay,
                workers=workers,
                min_products_per_category=min_products_per_category,
                debug_dir=debug_dir,
                allow_partial=allow_partial,
            )
            result = subprocess.run(cmd, check=False)

            parquet_path, is_partial = find_source_parquet(
                staging_dir, spec["product_prefix"], date_tag, allow_partial
            )
            quality_report = read_quality_report(
                staging_dir, spec["quality_prefix"], date_tag
            )

            row_count = 0
            if parquet_path is not None:
                df_source = pd.read_parquet(parquet_path)
                df_source = df_source.reindex(columns=OUTPUT_FIELDS)
                row_count = len(df_source)
                if row_count > 0:
                    frames.append(df_source)

            if is_partial:
                any_partial = True

            passed = result.returncode == 0 and parquet_path is not None and not is_partial
            if not passed:
                all_passed = False

            source_summaries[source] = {
                "exit_code": result.returncode,
                "quality_gate_passed": passed,
                "partial": is_partial,
                "rows_loaded": row_count,
                "quality_report": quality_report,
            }
            logger.info(
                "Finished %s | exit_code=%s | rows=%s | partial=%s",
                source,
                result.returncode,
                row_count,
                is_partial,
            )

    if keep_source_outputs:
        partition_dir.mkdir(parents=True, exist_ok=True)
        execute_in_dir(partition_dir)
    else:
        with tempfile.TemporaryDirectory(prefix="retail_sources_") as tmp_dir:
            execute_in_dir(Path(tmp_dir))

    if frames:
        combined_df = pd.concat(frames, ignore_index=True)
        combined_df = combined_df.reindex(columns=OUTPUT_FIELDS)
        combined_df = combined_df.drop_duplicates(
            subset=["retail_source", "product_url"],
            keep="last",
        ).reset_index(drop=True)
    else:
        combined_df = pd.DataFrame(columns=OUTPUT_FIELDS)

    should_write = not combined_df.empty and (all_passed or allow_partial)
    written_files = []
    if should_write:
        written_files = save_combined_data(
            df=combined_df,
            partition_dir=partition_dir,
            output_format=output_format,
            partial=not all_passed or any_partial,
        )

    partition_dir.mkdir(parents=True, exist_ok=True)
    combined_report = {
        "crawl_date": date_tag,
        "partition_dir": str(partition_dir),
        "sources_requested": list(sources),
        "limit_per_category": limit_per_category or None,
        "all_sources_passed": all_passed,
        "allow_partial": allow_partial,
        "total_combined_products": int(len(combined_df)),
        "counts_by_source": (
            combined_df["retail_source"].value_counts().to_dict()
            if not combined_df.empty
            else {}
        ),
        "output_written": bool(written_files),
        "written_files": written_files,
        "sources": source_summaries,
    }
    report_path = partition_dir / "retail_quality.json"
    report_path.write_text(
        json.dumps(combined_report, ensure_ascii=False, indent=2),
        encoding="utf-8",
    )
    logger.info("Combined quality report saved: %s", report_path)
    logger.info("Total combined products: %s", len(combined_df))

    return bool(written_files) and (all_passed or allow_partial)


def main():
    parser = argparse.ArgumentParser(
        description="Run CellphoneS and FPT Shop extractors and merge Bronze outputs."
    )
    parser.add_argument(
        "--sources",
        nargs="+",
        choices=list(SOURCE_SPECS.keys()),
        default=list(SOURCE_SPECS.keys()),
        help="Retail sources to run (default: cellphones fpt).",
    )
    parser.add_argument(
        "--limit-per-category",
        type=int,
        default=0,
        help="Maximum products per category per source; 0 means crawl until exhausted.",
    )
    parser.add_argument(
        "--delay",
        type=float,
        default=1.5,
        help="Delay between listing requests/load-more actions (seconds).",
    )
    parser.add_argument(
        "--workers",
        type=int,
        default=4,
        help="Concurrent product HTTP workers for extractors that support it (FPT).",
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
        help="Minimum valid products required per category.",
    )
    parser.add_argument(
        "--debug-dir",
        type=Path,
        default=DEFAULT_DEBUG_DIR,
    )
    parser.add_argument(
        "--allow-partial",
        action="store_true",
        help="Write *_partial combined outputs even if a source fails the quality gate.",
    )
    parser.add_argument(
        "--keep-source-outputs",
        action="store_true",
        help="Also keep individual cellphones/fpt output files in --output-dir.",
    )

    args = parser.parse_args()

    if args.limit_per_category < 0:
        parser.error("--limit-per-category cannot be negative")
    if args.delay < 0:
        parser.error("--delay cannot be negative")
    if args.workers < 1:
        parser.error("--workers must be at least 1")
    if args.min_products_per_category <= 0:
        parser.error("--min-products-per-category must be positive")

    success = run_retail_extractor(
        sources=args.sources,
        limit_per_category=args.limit_per_category,
        delay=args.delay,
        workers=args.workers,
        output_dir=args.output_dir,
        output_format=args.format,
        min_products_per_category=args.min_products_per_category,
        debug_dir=args.debug_dir,
        allow_partial=args.allow_partial,
        keep_source_outputs=args.keep_source_outputs,
    )

    if not success:
        raise SystemExit(2)


if __name__ == "__main__":
    main()
