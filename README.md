
# Payment Reconciliation System

An event-driven data engineering pipeline for validating payment transactions across gateways, settlement providers, and bank statements.

The system brings together streaming ingestion, schema validation, distributed event processing, and lakehouse-based reconciliation to identify financial discrepancies and maintain an auditable transaction record.

**Core technologies:** Python · Apache Kafka · Avro · Apache Spark · Apache Iceberg · MinIO · Project Nessie · Trino · Metabase · Docker

---

## 1. The Problem

A successful payment does not necessarily mean that the merchant has received the correct settlement.

A payment typically generates information across three independent systems:

- **Payment gateway:** Records the amount collected from the customer.
- **Settlement provider:** Reports the amount payable to the merchant after applicable charges.
- **Bank statement:** Confirms the amount actually credited to the merchant's account.

These records may arrive at different times, use different formats, and contain inconsistent transaction references.

Manual reconciliation makes it difficult to identify:
- Incorrect settlement amounts and fee deductions.
- Missing or delayed transaction records.
- Duplicate payment and settlement entries.
- Currency and transaction-reference inconsistencies.
- Reversals and unresolved transactions.
- Differences between provider settlements and actual bank credits.

This project addresses these issues through an automated, multi-source reconciliation pipeline.

## 2. System Overview

The pipeline processes payment information through two primary ingestion paths:

| Processing path | Input | Responsibility |
|---|---|---|
| Streaming | Payment gateway webhooks | Capture, decode, deduplicate, and persist transaction events |
| Batch | Settlement CSV files | Validate provider records and reconcile them against stored transactions |
| Evidence | MT940 bank statements | Independently verify settlement credits |

All three sources contribute to a centralized Apache Iceberg table.

The reconciliation output is made available through Trino and Metabase for analytical queries and monitoring.

## 3. Architecture

```mermaid
flowchart TD
    A[Payment Gateway] --> B[Webhook Producer]
    B --> C[Apache Kafka / Redpanda]
    C --> D[Avro Schema Validation]
    D --> E[Deduplication and DLQ]
    E --> F[Apache Iceberg]

    G[Settlement Providers] --> H[Settlement CSV]
    H --> I[Pandera Validation]
    I --> J[Apache Spark]
    J --> F

    K[Bank Statements] --> L[MT940 Processing]
    L --> J

    F --> M[Reconciliation MERGE]
    M --> N[WAP Branch and Quality Gates]
    N --> O[Published Iceberg Table]

    O --> P[Trino]
    P --> Q[Metabase Dashboard]
```

### Technology responsibilities

| Component | Purpose |
|---|---|
| Webhooks | Receive payment transaction events |
| Apache Kafka / Redpanda | Decouple producers and consumers through event streaming |
| Apache Avro | Serialize events using schema-based contracts |
| Dead Letter Queue | Isolate records that cannot be decoded or processed |
| Pandera | Validate incoming settlement data |
| Apache Spark | Execute large-scale batch transformations and reconciliation |
| Apache Iceberg | Maintain structured transactional datasets |
| Project Nessie | Manage catalog references and isolated table branches |
| MinIO | Provide S3-compatible object storage locally |
| Trino | Query reconciled datasets |
| Metabase | Visualize reconciliation results |

## 4. Transaction Processing Lifecycle

### Stage 1 — Event ingestion

Payment gateway events enter the system through webhooks.

The streaming producer publishes events to Kafka using Avro serialization. Consumers validate the incoming schema, process transaction identifiers, and prevent duplicate records from entering the reconciliation dataset.

Records that cannot be decoded are routed to a Dead Letter Queue (DLQ).

### Stage 2 — Settlement ingestion

Settlement files are received from payment providers and validated before Spark processing.

The pipeline supports provider-normalized settlement data for Razorpay, Cashfree, and PayU.

Validation covers data contracts, required fields, transaction identifiers, and other integrity checks. Invalid records are quarantined instead of silently entering the reconciliation process.

### Stage 3 — Fee calculation

The expected settlement amount is calculated using integer-based paise arithmetic.

For example, consider a ₹1,000 card transaction:

| Description | Amount |
|---|---:|
| Original transaction | ₹1,000.00 |
| MDR (2%) | ₹20.00 |
| GST on MDR (18%) | ₹3.60 |
| Expected settlement | ₹976.40 |

The calculation is performed using integer arithmetic to avoid floating-point precision errors.

```python
fee_before_gst = (amount_paise * mdr_bps + 5000) // 10000
gst_paise = (fee_before_gst * gst_bps + 5000) // 10000
net_paise = amount_paise - fee_before_gst - gst_paise
```

The system also supports versioned rate cards, effective dates, and merchant-specific overrides.

### Stage 4 — Multi-source reconciliation

The batch pipeline compares gateway transactions with provider settlement records and bank statement evidence.

It evaluates:
- Transaction identity and amount consistency.
- Expected versus actual fee deductions.
- Missing webhook and settlement records.
- Duplicate transaction entries.
- Currency mismatches.
- Reversals and late-arriving records.
- Actual bank credit evidence.

Reconciliation is performed through Apache Spark and Iceberg MERGE operations.

### Stage 5 — Controlled publishing

The pipeline uses a Write-Audit-Publish (WAP) approach.

Each batch is written to an isolated Iceberg branch rather than immediately modifying the production reference.

Before publishing, the pipeline evaluates quality conditions such as:
- Minimum reconciliation match rate.
- Residual and exception thresholds.
- Late transaction SLA conditions.

A batch is published to `main` only when the required checks pass. Failed batches do not become visible through the production table reference.

This prevents incomplete or invalid reconciliation runs from being published.

## 5. Reconciliation Outcomes

Each transaction receives a status based on the validation and matching results.

| Status | Meaning |
|---|---|
| `MATCHED` | Transaction and settlement are reconciled with required evidence |
| `EXCEPTION_FEE_MISMATCH` | Actual settlement differs from expected fee-adjusted amount |
| `EXCEPTION_MISSING_WEBHOOK` | Corresponding gateway event is unavailable |
| `EXCEPTION_MISSING_BANK_STATEMENT` | Independent bank evidence is unavailable |
| `EXCEPTION_DUPLICATE_SETTLEMENT` | Duplicate settlement entry detected |
| `EXCEPTION_DUPLICATE_WEBHOOK` | Duplicate webhook event detected |
| `EXCEPTION_INVALID` | Record fails validation |
| `EXCEPTION_CURRENCY_MISMATCH` | Transaction currencies are inconsistent |
| `EXCEPTION_LATE_UNRESOLVED` | Transaction remains unresolved beyond the configured SLA |
| `EXCEPTION_REVERSAL` | Reversal-related discrepancy detected |
| `PENDING_RECONCILIATION` | Transaction is awaiting reconciliation |

The complete field definitions and status descriptions are maintained in [`docs/DATA_DICTIONARY.md`](docs/DATA_DICTIONARY.md).

## 6. Reliability and Data Integrity

The system incorporates several controls to make repeated processing and failure recovery safer.

**Idempotent processing**

Repeated batch execution uses idempotent MERGE operations to avoid creating duplicate transaction records.

**Schema enforcement**

Avro schema validation and schema-ID drift detection protect the streaming ingestion path from incompatible event contracts.

**Duplicate detection**

Streaming deduplication and batch-level duplicate checks identify repeated webhook and settlement records.

**Dead Letter Queue**

Undecodable streaming records are isolated for investigation and controlled replay.

**Maker-checker controls**

DLQ replay requires a documented reason and an approver. Corrections are maintained through an append-only journal.

**Input validation**

Pandera contracts, quarantine handling, an issuer-prefixed Luhn PAN guard, and a content-hash file registry strengthen input integrity.

**Controlled data publication**

WAP branches and reconciliation quality gates prevent failed batch runs from being published to the production reference.

## 7. Analytics and Monitoring

Reconciled Iceberg data is queried through Trino and exposed through Metabase.

Example query:

```sql
SELECT
    reconciliation_status,
    COUNT(*) AS transaction_count,
    SUM(amount_paise) / 100.0 AS total_amount_inr
FROM nessie.db.webhooks
GROUP BY reconciliation_status
ORDER BY transaction_count DESC;
```

The analytical layer supports transaction-level investigation and aggregate reconciliation monitoring.

See [`docs/DASHBOARD.md`](docs/DASHBOARD.md) for the dashboard walkthrough.

## 8. Performance Evaluation

The implementation has been evaluated using a real financial transaction dataset containing approximately 13.3 million card transactions.

The following results are reported in the repository's benchmark documentation.

| Evaluation | Measured result |
|---|---:|
| Kafka producer throughput | 224,237 messages/sec |
| Kafka-to-Iceberg ingestion | 12,832 rows/sec |
| Validation throughput — Polars | 7.07M rows/sec |
| Validation throughput — Manual | 2.93M rows/sec |
| Validation throughput — Pandera | 1.24M rows/sec |
| Validation throughput — Pydantic | 132K rows/sec |
| Iceberg MERGE — 1M rows, 50% update mix | 11.21 sec |
| Iceberg MERGE — 5M rows, 50% update mix | 19.81 sec |
| Iceberg MERGE — 12M rows, 50% update mix | 34.32 sec |
| Full-run reconciliation match rate | 94.71% |
| End-to-end reconciliation rate | 89.98% |

The full 12.6M-row end-to-end run completed in approximately five minutes, including validation, reconciliation, and analytical mart generation.

**Benchmark interpretation:** The 94.71% result represents the benchmark mix gate, whereas 89.98% is the reported end-to-end reconciliation result. They are separate measurements, not interchangeable accuracy figures.

Detailed methodology and reproducibility instructions are available in [`docs/REAL_DATA.md`](docs/REAL_DATA.md) and [`docs/BENCHMARKS.md`](docs/BENCHMARKS.md).

## 9. Running Locally

The project provides a Docker-based local environment using MinIO, Nessie, Redpanda, Trino, and Metabase.

### Prerequisites

- Docker and Docker Compose
- Python
- pip

### Setup

Clone the repository:

```bash
git clone https://github.com/abhinavpajith/-Payment-Reconciliation-System_APA.git

cd -Payment-Reconciliation-System_APA
```

Create the environment configuration:

```bash
cp .env.example .env
```

Start the supporting services:

```bash
docker compose up -d
```

Install the project and development dependencies:

```bash
pip install -e ".[dev]"
```

Execute the reconciliation pipeline:

```bash
python -m src.pipeline --date 2026-09-04
```

### Access the services

| Service | Local endpoint |
|---|---|
| Trino | http://localhost:8080 |
| Metabase | http://localhost:3001 |

For Metabase, configure the Trino connection with:

```text
Host: trino
Port: 8080
Catalog: nessie
Schema: db
```

For detailed configuration and troubleshooting, refer to [`docs/LOCAL_SETUP.md`](docs/LOCAL_SETUP.md).

## 10. Cloud Infrastructure

The repository includes LocalStack-based Terraform infrastructure to validate cloud infrastructure-as-code workflows without requiring a paid cloud deployment.

The cloud-oriented architecture uses:
- Amazon S3 for object storage.
- AWS Glue for catalog integration.
- AWS KMS for encryption-related infrastructure.
- S3 lifecycle policies for storage management.

The local Compose environment remains the supported deployment path.

## 11. Project Documentation

| Document | Description |
|---|---|
| [Architecture](docs/ARCHITECTURE.md) | System design and component interactions |
| [Local Setup](docs/LOCAL_SETUP.md) | Environment configuration and execution |
| [Data Dictionary](docs/DATA_DICTIONARY.md) | Dataset fields and reconciliation statuses |
| [Dashboard](docs/DASHBOARD.md) | Analytics and dashboard walkthrough |
| [Benchmarks](docs/BENCHMARKS.md) | Performance measurements and artifacts |
| [Real Data Evaluation](docs/REAL_DATA.md) | Dataset, methodology, and reproducibility |
| [Security Policy](SECURITY.md) | Security and data-handling information |

## 12. Current Scope

Implemented capabilities include:
- Event-driven webhook ingestion.
- Avro-based event serialization and schema validation.
- Duplicate detection and DLQ handling.
- Provider-normalized settlement ingestion.
- Three-source reconciliation with bank statement evidence.
- Spark-based reconciliation and Iceberg MERGE operations.
- WAP-based batch publishing and quality gates.
- Maker-checker correction workflows.
- Trino analytical queries and Metabase dashboards.
- Large-scale performance evaluation.

Kubernetes manifests are not currently included. Docker Compose is the supported deployment approach.

## License

This project is licensed under **Creative Commons Attribution 4.0 International (CC BY 4.0)**.

See [`LICENSE`](LICENSE) for details. Third-party-derived transaction datasets are excluded from redistribution; refer to [`SECURITY.md`](SECURITY.md) for the applicable restrictions.
