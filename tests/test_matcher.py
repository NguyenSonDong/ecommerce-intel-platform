"""Offline unit tests for the 3-layer Tiki/CellphoneS SKU matcher."""

import pandas as pd
import pytest

from src.ingestion.matcher import (
    MAPPING_COLUMNS,
    NEGATIVE_KEYWORDS,
    brands_compatible,
    export_dim_product_mapping,
    find_match_candidates,
    model_codes_compatible,
    passes_category_and_price_gate,
    passes_negative_filter,
    passes_price_sanity_gate,
)


class TestLayer1NegativeKeywords:
    @pytest.mark.parametrize(
        "noisy_name",
        [
            "Bàn phím giả cơ gaming có dây LED RGB",
            "Ốp lưng bảo vệ hộp sạc AirPods Pro",
            "Miếng pad chuột gaming cỡ lớn 80x30cm",
            "Lót chuột văn phòng chống trượt",
            "Loa soundbar để bàn kết nối Bluetooth",
            "Tai nghe Sony WF-1000XM5 likenew 99%",
            "Bộ keycap PBT xuyên led 104 phím",
            "Combo bàn phím và chuột không dây",
            "Túi đựng tai nghe chống sốc",
            "Đệm tai nghe thay thế Sony WH-1000XM4",
            "Dây sạc nhanh Type-C 100W 1.5m",
            "Sạc dự phòng Anker cũ nobox",
            "Switch lẻ Cherry MX Red cho bàn phím cơ",
            "Feet chuột PTFE thay thế Logitech G Pro",
            "Bao da loa JBL Flip 6 chống va đập",
        ],
    )
    def test_blocks_negative_keywords(self, noisy_name: str) -> None:
        assert not passes_negative_filter(noisy_name)

    def test_all_spec_negative_keywords_are_covered(self) -> None:
        for keyword in NEGATIVE_KEYWORDS:
            assert not passes_negative_filter(f"Sản phẩm {keyword} chính hãng")

    def test_allows_clean_in_scope_products(self) -> None:
        assert passes_negative_filter("Tai nghe Bluetooth Sony WF-C510")
        assert passes_negative_filter("Sạc dự phòng Anker 10000mAh PD 20W")
        assert passes_negative_filter("Bàn phím cơ không dây Keychron K2 Pro")


class TestLayer2CategoryAndPriceGate:
    def test_rejects_different_category(self) -> None:
        assert not passes_category_and_price_gate(
            "wireless_earbuds",
            "power_bank",
            1_000_000,
            1_000_000,
        )

    def test_rejects_large_price_mismatch(self) -> None:
        assert not passes_price_sanity_gate(2_000_000, 200_000)
        assert not passes_category_and_price_gate(
            "wireless_earbuds",
            "wireless_earbuds",
            2_000_000,
            200_000,
        )
        assert not passes_price_sanity_gate(1_000_000, 640_000)

    def test_allows_same_category_and_price_within_gate(self) -> None:
        assert passes_category_and_price_gate(
            "wireless_earbuds",
            "wireless_earbuds",
            1_000_000,
            650_000,
        )
        assert passes_category_and_price_gate(
            "wireless_mouse",
            "wireless_mouse",
            1_490_000,
            1_390_000,
        )

    def test_brand_and_model_guards(self) -> None:
        assert brands_compatible("Apple", "Apple Chính hãng")
        assert brands_compatible("Alpha", "Alpha Works")
        assert brands_compatible(None, "Sony")
        assert not brands_compatible("Yoobao", "Xiaomi")

        assert model_codes_compatible(
            "Bàn Phím Cơ Gaming Asus RA07 TUF K3 GEN II",
            "Bàn phím cơ Asus Tuf Gaming K3 Gen II",
        )
        assert not model_codes_compatible(
            "Bàn Phím Cơ DareU EK87",
            "Bàn phím cơ Dareu EK810",
        )


class TestLayer3MatchingAndMappingExport:
    def test_find_match_candidates_filters_and_matches(self) -> None:
        tiki_df = pd.DataFrame(
            [
                {
                    "product_id": 274010001,
                    "spid": 999000111,
                    "name": "Tai nghe Bluetooth Sony WF-C510 chính hãng",
                    "brand_name": "Sony",
                    "category": "wireless_earbuds",
                    "price": 1_390_000,
                },
                {
                    "product_id": 274010002,
                    "spid": 999000222,
                    "name": "Ốp bảo vệ tai nghe Sony WF-C510",
                    "brand_name": "Sony",
                    "category": "wireless_earbuds",
                    "price": 120_000,
                },
                {
                    "product_id": 274010003,
                    "spid": 999000333,
                    "name": "Tai nghe Sony WF-C510",
                    "brand_name": "Sony",
                    "category": "power_bank",
                    "price": 1_390_000,
                },
                {
                    "product_id": 274010004,
                    "spid": 999000444,
                    "name": "Tai nghe Bluetooth True Wireless JBL WF-C510",
                    "brand_name": "JBL",
                    "category": "wireless_earbuds",
                    "price": 1_450_000,
                },
            ]
        )
        retail_df = pd.DataFrame(
            [
                {
                    "retail_source": "cellphones",
                    "retail_sku": "CPS-SONY-WFC510",
                    "product_name": "Tai nghe Bluetooth Sony WF-C510",
                    "brand_name": "Sony",
                    "category": "wireless_earbuds",
                    "sale_price": 1_490_000,
                }
            ]
        )

        candidates = find_match_candidates(tiki_df, retail_df)

        assert len(candidates) == 1
        row = candidates.iloc[0]
        assert str(row["tiki_product_id"]) == "274010001"
        assert row["retail_sku"] == "CPS-SONY-WFC510"
        assert row["fuzzy_score"] >= 82.0
        assert row["price_ratio"] >= 0.65

    def test_export_dim_product_mapping_format(self, tmp_path) -> None:
        candidates = pd.DataFrame(
            [
                {
                    "approved": 1,
                    "canonical_product_id": "CP_0001",
                    "category": "wireless_earbuds",
                    "match_confidence": 0.96,
                    "tiki_product_id": "274010001",
                    "tiki_name": "Tai nghe Bluetooth Sony WF-C510",
                    "tiki_brand": "Sony",
                    "retail_source": "cellphones",
                    "retail_sku": "CPS-SONY-WFC510",
                    "retail_name": "Tai nghe Bluetooth Sony WF-C510",
                    "retail_brand": "Sony",
                    "canonical_name": "Tai nghe Bluetooth Sony WF-C510",
                },
                {
                    "approved": 0,
                    "canonical_product_id": "CP_0002",
                    "category": "power_bank",
                    "match_confidence": 0.85,
                    "tiki_product_id": "274010099",
                    "tiki_name": "Sạc dự phòng sai model",
                    "tiki_brand": "Anker",
                    "retail_source": "cellphones",
                    "retail_sku": "CPS-ANKER-999",
                    "retail_name": "Sạc dự phòng khác",
                    "retail_brand": "Anker",
                    "canonical_name": "Sạc dự phòng khác",
                },
            ]
        )

        out_csv = tmp_path / "dim_product_mapping.csv"
        export_dim_product_mapping(candidates, output_path=out_csv, verified_by="TV2")

        exported = pd.read_csv(out_csv, encoding="utf-8")
        assert list(exported.columns) == MAPPING_COLUMNS
        assert len(exported) == 2

        tiki_row = exported[exported["source"] == "tiki"].iloc[0]
        cps_row = exported[exported["source"] == "cellphones"].iloc[0]

        assert tiki_row["canonical_product_id"] == "CP_0001"
        assert str(tiki_row["platform_product_id"]) == "274010001"
        assert cps_row["canonical_product_id"] == "CP_0001"
        assert cps_row["platform_product_id"] == "CPS-SONY-WFC510"
        assert tiki_row["verified_by"] == "TV2"
        assert cps_row["verified_by"] == "TV2"
