"""
Challenge 6 — The Contract: Data Contracts for downstream consumers.

Two consumers:
  1. Analytics / BI team — reads dim_customer from Gold
  2. Marketing automation — reads customer email/opt-in list from Gold

Contracts defined with Pydantic v2.
Contract violations are reported and can break the pipeline (strict mode).

Run: pytest contracts/test_contracts.py -v
  or: python contracts/validate_contracts.py
"""

from pydantic import BaseModel, EmailStr, Field, field_validator, model_validator
from typing import Optional
import re


# ─── Consumer 1: Analytics / BI ──────────────────────────────────────────────

class GoldenCustomerRecord(BaseModel):
    """
    Data contract for dim_customer (Gold layer).
    Consumed by: Analytics team, Power BI, Tableau.
    
    PRODUCER GUARANTEES:
    - golden_id is always present and unique
    - email is valid format or empty string (never None)
    - match_confidence is between 0 and 1
    - source_count is at least 1
    """
    golden_id: str = Field(..., min_length=36, max_length=36,
                           description="UUID v4 uniquely identifying this golden record")
    full_name: str = Field(default="", description="Full name from highest-priority source")
    first_name: str = Field(default="")
    last_name: str = Field(default="")
    email: str = Field(default="", description="Normalised email, empty string if unknown")
    phone: str = Field(default="", description="10-digit phone, empty string if unknown")
    date_of_birth: str = Field(default="", description="YYYY-MM-DD or empty string")
    total_spend_usd: float = Field(default=0.0, ge=0.0)
    in_loyalty: bool = Field(default=False)
    match_confidence: float = Field(..., ge=0.0, le=1.0,
                                    description="Matching confidence score 0.0–1.0")
    source_count: int = Field(..., ge=1, description="Number of source systems this record appeared in")
    primary_source: str = Field(..., description="Which source system won survivorship")

    @field_validator("email")
    @classmethod
    def email_format(cls, v):
        if v == "":
            return v
        if not re.match(r"^[^@\s]+@[^@\s]+\.[^@\s]+$", v):
            raise ValueError(f"Invalid email format: {v!r}")
        return v.lower()

    @field_validator("date_of_birth")
    @classmethod
    def dob_format(cls, v):
        if v == "":
            return v
        if not re.match(r"^\d{4}-\d{2}-\d{2}$", v):
            raise ValueError(f"DOB must be YYYY-MM-DD, got: {v!r}")
        return v

    @field_validator("phone")
    @classmethod
    def phone_digits_only(cls, v):
        if v == "":
            return v
        if not re.match(r"^\d{10}$", v):
            raise ValueError(f"Phone must be 10 digits, got: {v!r}")
        return v

    @field_validator("primary_source")
    @classmethod
    def valid_source(cls, v):
        allowed = {"pos", "ecommerce", "loyalty", "crm"}
        if v not in allowed:
            raise ValueError(f"primary_source must be one of {allowed}, got: {v!r}")
        return v


# ─── Consumer 2: Marketing Automation ────────────────────────────────────────

class MarketingCustomerRecord(BaseModel):
    """
    Data contract for marketing automation system.
    Consumed by: email platform (Mailchimp, Salesforce Marketing Cloud, etc.)
    
    PRODUCER GUARANTEES:
    - golden_id present
    - email is valid (non-empty) — marketing list should never have empty emails
    - opted_in is explicit boolean
    - tier is one of the defined loyalty tiers or 'none'
    """
    golden_id: str = Field(..., min_length=36, max_length=36)
    email: str = Field(..., min_length=5, description="Marketing requires valid email — no empty strings")
    full_name: str = Field(default="Unknown")
    opted_in: bool = Field(..., description="Email marketing consent — mandatory field")
    loyalty_tier: str = Field(default="none", description="Bronze/Silver/Gold/Platinum/none")
    total_spend_usd: float = Field(default=0.0, ge=0.0)
    segment: Optional[str] = Field(default=None)

    @field_validator("email")
    @classmethod
    def email_must_be_valid(cls, v):
        if not re.match(r"^[^@\s]+@[^@\s]+\.[^@\s]+$", v):
            raise ValueError(f"Marketing contract requires valid email. Got: {v!r}")
        return v.lower()

    @field_validator("loyalty_tier")
    @classmethod
    def valid_tier(cls, v):
        allowed = {"bronze", "silver", "gold", "platinum", "none"}
        if v.lower() not in allowed:
            raise ValueError(f"loyalty_tier must be one of {allowed}, got: {v!r}")
        return v.lower()
