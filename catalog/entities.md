# Data Catalog — Fabrikam Retail Core Entities

> Written for analysts. If you're an engineer looking for schema specs, see `/decisions/` and the Pydantic models in `/contracts/`.

---

## Customer (Golden Record)

**What is it?**  
The single, unified view of a Fabrikam customer. One row = one real person, even if they have accounts in multiple Fabrikam systems.

**Where does it live?**  
`data/lake/gold/dim_customer.parquet`  
Refreshed by the customer mastering pipeline. Updated daily at 3am UTC.

**Can I trust it?**  
Yes, with caveats. Every record has a `match_confidence` score:

| Confidence | What it means | What to do |
|---|---|---|
| 1.0 | Email matched exactly across sources | Fully reliable |
| 0.85–0.99 | Phone + name matched | Reliable for most analysis |
| 0.70–0.84 | Name similarity + phone | Use for trends, not individual comms |
| < 0.70 | Single-source only | Treat as unverified |

**Key fields:**

| Field | Type | Notes |
|---|---|---|
| `golden_id` | UUID | Primary key. Stable across pipeline runs. |
| `full_name` | string | From highest-priority source (CRM > Ecom > Loyalty > POS) |
| `email` | string | Normalised (lowercase, trimmed). Empty string if unknown. |
| `phone` | string | 10 digits only. Empty string if unknown. |
| `date_of_birth` | YYYY-MM-DD | Available for POS customers mainly. |
| `total_spend_usd` | float | Sum across all sources. May double-count if matching is imperfect. |
| `in_loyalty` | boolean | True if they have a Loyalty Program membership. |
| `match_confidence` | float 0–1 | How confident we are this is one person across sources. |
| `source_count` | int | How many systems this person was seen in. |
| `source_ids` | JSON string | Map of source name → source-specific ID. |
| `primary_source` | string | Which system's data "won" for name/contact fields. |

**Known issues:**
- ~15% of POS records have no phone number — these will not match to other sources
- CRM data from AcmeCorp merger uses a different ID scheme (ACM-XXXXXX)
- Loyalty file historically had encoding issues (now fixed in Silver layer)
- `total_spend_usd` is approximate — POS amounts converted from cents, may have rounding

**Who owns it?**  
Data Engineering team. Questions → #data-platform Slack channel.

---

## Customer Identities

**What is it?**  
A mapping table from every source-specific ID to the unified `golden_id`. This is the lineage anchor — if you have a POS `cust_id` and need to know who it is in the Golden Record, look here.

**Where does it live?**  
`data/lake/gold/customer_identities.parquet`

**Key fields:**

| Field | Notes |
|---|---|
| `source` | Which system: `pos`, `ecommerce`, `loyalty`, `crm` |
| `source_id` | The ID in that system (e.g. `POS01001`, `LYL-05042`) |
| `golden_id` | The unified customer UUID |

**Example query (DuckDB):**
```sql
SELECT g.*
FROM 'data/lake/gold/customer_identities.parquet' i
JOIN 'data/lake/gold/dim_customer.parquet' g ON i.golden_id = g.golden_id
WHERE i.source = 'pos' AND i.source_id = 'POS01001';
```

---

## Source Systems Reference

| System | Coverage | ID format | Encoding | Reliability |
|---|---|---|---|---|
| POS | In-store purchases | `POSXXXXX` | UTF-8 | Good, no email |
| E-Commerce | Online orders | UUID v4 | UTF-8 | Good, has email |
| Loyalty | Rewards members | `LYL-XXXXX` | **Latin-1** (fixed at Bronze) | Good, phone reliable |
| CRM (AcmeCorp) | Merger customers | `ACM-XXXXXX` | UTF-8 | Timestamps in epoch ms (fixed at Silver) |

---

## Freshness SLA

| Layer | Refresh frequency | SLA |
|---|---|---|
| Bronze | Real-time (CDC) or daily (batch) | T+1 hour |
| Silver | Daily | T+2 hours |  
| Gold | Daily | T+4 hours |

*T = source system update time*
