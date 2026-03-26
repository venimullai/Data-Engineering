# ADR-003 — Customer Matching & Survivorship Strategy

**Status:** Accepted  
**Date:** 2026-03-26  

## Context

The same physical customer has up to 4 different IDs across POS, E-Commerce, Loyalty,
and CRM. We need to match them into a single golden record without over-merging
(false positives destroy trust) or under-merging (defeats the purpose).

## Matching Strategy — Deterministic First, Probabilistic Second

### Tier 1: Exact Match (confidence 1.0)
- Normalised email address match (lowercase, trim)

### Tier 2: Strong Match (confidence 0.85–0.99)
- Normalised phone (digits only, last 10) + last name (lowercase, trim)
- First name (lowercase, soundex) + last name (lowercase) + DOB

### Tier 3: Probabilistic (confidence 0.60–0.84)
- Jaro-Winkler similarity on full name > 0.92 + normalised phone match
- Normalised email domain + name similarity > 0.90

### Below 0.60: No merge
- Flag as "potential match" for human review queue

## Survivorship Rules

When multiple source records merge into one golden record, we pick field values by priority:

| Field | Priority |
|---|---|
| email | CRM > E-Commerce > Loyalty > POS |
| phone | Loyalty > CRM > E-Commerce > POS |
| name | CRM > E-Commerce > Loyalty > POS |
| address | CRM > POS |
| date_of_birth | Loyalty > POS (POS has DOB field) |

**Tie-break**: most recently updated record wins.

## Hint Acknowledgement

The scenario hints to timebox this. We've done that:
- No ML matching (overkill for POC, no training data)
- No Splink or Record Linkage Toolkit (no spark dependency)
- Deterministic + simple Jaro-Winkler only
- Golden record generates in < 5 seconds on 50k records

## Confidence Score Output

Each golden record carries:
- `match_confidence`: 0.0–1.0
- `source_ids`: dict mapping source name → source ID
- `source_count`: number of source systems the record was seen in
- `survivorship_notes`: which source won for each disputed field
