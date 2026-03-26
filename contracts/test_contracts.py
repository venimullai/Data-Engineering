"""
Challenge 6 — Contract enforcement tests.
These tests are the "tripwire" that prevents producers from silently breaking consumers.

Run: pytest contracts/test_contracts.py -v
"""

import os
import sys
import json
import pytest
import pandas as pd
from pydantic import ValidationError

# Add parent dir to path
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from contracts.models import GoldenCustomerRecord, MarketingCustomerRecord

BASE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
GOLD_DIR = os.path.join(BASE, "data", "lake", "gold")


# ─── Unit tests: contract model validation ────────────────────────────────────

class TestGoldenCustomerContract:

    def test_valid_full_record(self):
        rec = GoldenCustomerRecord(
            golden_id="a" * 36,
            email="john.doe@example.com",
            phone="5551234567",
            match_confidence=0.95,
            source_count=2,
            primary_source="crm",
        )
        assert rec.email == "john.doe@example.com"

    def test_empty_email_allowed(self):
        rec = GoldenCustomerRecord(
            golden_id="b" * 36, email="", match_confidence=0.5,
            source_count=1, primary_source="pos",
        )
        assert rec.email == ""

    def test_invalid_email_rejected(self):
        with pytest.raises(ValidationError) as exc_info:
            GoldenCustomerRecord(
                golden_id="c" * 36, email="not-an-email",
                match_confidence=0.5, source_count=1, primary_source="crm",
            )
        assert "email" in str(exc_info.value).lower()

    def test_confidence_out_of_range(self):
        with pytest.raises(ValidationError):
            GoldenCustomerRecord(
                golden_id="d" * 36, email="", match_confidence=1.5,
                source_count=1, primary_source="crm",
            )

    def test_invalid_primary_source(self):
        with pytest.raises(ValidationError):
            GoldenCustomerRecord(
                golden_id="e" * 36, email="", match_confidence=0.8,
                source_count=1, primary_source="mystery_system",
            )

    def test_phone_must_be_10_digits(self):
        with pytest.raises(ValidationError):
            GoldenCustomerRecord(
                golden_id="f" * 36, email="", phone="123",
                match_confidence=0.8, source_count=1, primary_source="crm",
            )

    def test_dob_format_enforced(self):
        with pytest.raises(ValidationError):
            GoldenCustomerRecord(
                golden_id="g" * 36, email="", date_of_birth="01/15/1990",
                match_confidence=0.8, source_count=1, primary_source="pos",
            )


class TestMarketingContract:

    def test_valid_marketing_record(self):
        rec = MarketingCustomerRecord(
            golden_id="h" * 36,
            email="customer@brand.com",
            opted_in=True,
            loyalty_tier="Gold",
        )
        assert rec.loyalty_tier == "gold"  # normalized to lowercase

    def test_empty_email_rejected_for_marketing(self):
        """Marketing contract is STRICTER than analytics — no empty emails."""
        with pytest.raises(ValidationError):
            MarketingCustomerRecord(
                golden_id="i" * 36, email="", opted_in=True,
            )

    def test_invalid_tier_rejected(self):
        with pytest.raises(ValidationError):
            MarketingCustomerRecord(
                golden_id="j" * 36, email="a@b.com",
                opted_in=False, loyalty_tier="Super Diamond Elite",
            )

    def test_opted_in_required(self):
        with pytest.raises(ValidationError):
            MarketingCustomerRecord(
                golden_id="k" * 36, email="a@b.com",
                # opted_in missing
            )


# ─── Integration tests: validate actual Gold data against contracts ────────────

class TestGoldDataContracts:

    @pytest.fixture(scope="class")
    def golden_df(self):
        path = os.path.join(GOLD_DIR, "dim_customer.parquet")
        if not os.path.exists(path):
            pytest.skip("Gold data not generated yet — run pipeline first")
        return pd.read_parquet(path)

    def test_all_golden_ids_present(self, golden_df):
        assert golden_df["golden_id"].notna().all(), "golden_id must never be null"

    def test_no_duplicate_golden_ids(self, golden_df):
        dupes = golden_df["golden_id"].duplicated().sum()
        assert dupes == 0, f"Found {dupes} duplicate golden_ids"

    def test_confidence_scores_in_range(self, golden_df):
        out_of_range = ((golden_df["match_confidence"] < 0) | (golden_df["match_confidence"] > 1)).sum()
        assert out_of_range == 0, f"{out_of_range} records have confidence scores outside [0,1]"

    def test_source_count_at_least_one(self, golden_df):
        invalid = (golden_df["source_count"] < 1).sum()
        assert invalid == 0, f"{invalid} records have source_count < 1"

    def test_primary_source_is_valid(self, golden_df):
        allowed = {"pos", "ecommerce", "loyalty", "crm"}
        invalid = ~golden_df["primary_source"].isin(allowed)
        assert invalid.sum() == 0, f"{invalid.sum()} records have invalid primary_source values"

    def test_sample_records_pass_contract(self, golden_df):
        """Validate a sample of actual records against the Pydantic contract."""
        sample = golden_df.head(20).fillna("").to_dict("records")
        violations = []
        for rec in sample:
            try:
                GoldenCustomerRecord(**rec)
            except Exception as e:
                violations.append({"record": rec.get("golden_id"), "error": str(e)})
        assert len(violations) == 0, f"Contract violations:\n{violations}"
