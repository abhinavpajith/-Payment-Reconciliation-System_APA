
# Payment Reconciliation System

An event-driven payment reconciliation pipeline designed to compare gateway transactions, settlement records, and bank statement evidence.

The project combines streaming ingestion, schema-based event serialization, distributed processing, and Apache Iceberg to identify settlement discrepancies, handle duplicate events, and maintain traceable reconciliation records.

**Technology Stack:** Python · Apache Kafka / Redpanda · Apache Avro · Apache Spark · Apache Iceberg · Project Nessie · MinIO · Trino · Metabase · Apache Airflow · Docker

---

## Table of Contents

1. [Overview](#1-overview)
2. [The Reconciliation Problem](#2-the-reconciliation-problem)
3. [System Architecture](#3-system-architecture)
4. [Data Ingestion](#4-data-ingestion)
5. [Reconciliation Workflow](#5-reconciliation-workflow)
6. [Fee Calculation](#6-fee-calculation)
7. [Reconciliation Results](#7-reconciliation-results)
8. [Data Quality and Reliability](#8-data-quality-and-reliability)
9. [Lakehouse and Data Publishing](#9-lakehouse-and-data-publishing)
10. [Analytics and Querying](#10-analytics-and-querying)
11. [Performance Evaluation](#11-performance-evaluation)
12. [Local Development Setup](#12-local-development-setup)
13. [Available Development Commands](#13-available-development-commands)
14. [Cloud Infrastructure](#14-cloud-infrastructure)
15. [Security Considerations](#15-security-considerations)
16. [Project Scope](#16-project-scope)
17. [License](#17-license)

---

## 1. Overview

Payment reconciliation is the process of verifying whether transactions recorded by a payment gateway correspond to the amounts reported by settlement providers and ultimately credited to a merchant's bank account.

This project implements a multi-source reconciliation workflow that processes:

- Payment gateway webhook events.
- Payment provider settlement records.
- Bank statement evidence in MT940 format.

The pipeline combines event-driven ingestion with batch processing to identify mismatches, calculate expected settlement amounts, detect duplicate records, and classify unresolved transactions.

### Key capabilities

| Capability | Implementation |
|---|---|
| Event ingestion | Webhooks and Kafka-compatible streaming |
| Event serialization | Apache Avro |
| Schema validation | Schema-based event contracts |
| Batch ingestion | Provider settlement files |
| Data validation | Pandera and Pydantic |
| Distributed processing | Apache Spark |
| Table storage | Apache Iceberg |
| Catalog management | Project Nessie |
| Duplicate handling | Deduplication and idempotent processing |
| Failure handling | Dead Letter Queue |
| Controlled publishing | Write-Audit-Publish |
| Analytical queries | Trino |
| Visualization | Metabase |

---

## 2. The Reconciliation Problem

A payment marked successful by a gateway does not necessarily mean that the merchant received the expected amount.

Consider a transaction of ₹1,000.

The gateway records ₹1,000 as collected, while the settlement provider may deduct its processing fee and applicable GST before transferring the remaining amount.

Consequently, three independent records must be compared:

| Source | Information recorded |
|---|---|
| Payment gateway | Original transaction amount and payment status |
| Settlement provider | Settlement amount and applicable deductions |
| Bank statement | Actual amount credited to the merchant |

Differences can arise from:

- Incorrect fee deductions.
- Missing webhook events.
- Delayed settlement records.
- Duplicate transactions.
- Currency inconsistencies.
- Refunds and reversals.
- Incorrect or incomplete bank credits.

The objective is to identify these differences systematically rather than relying on manual spreadsheet comparisons.

---

## 3. System Architecture

The system separates transaction ingestion from settlement processing.

Gateway events follow a streaming ingestion path, while settlement files and bank statement evidence are processed through the batch pipeline.

Both paths contribute to the reconciliation dataset stored in Apache Iceberg.

```mermaid
flowchart TD

    A[Payment Gateway] --> B[Webhook Producer]

    B --> C[Kafka / Redpanda]

    C --> D[Avro Serialization and Validation]

    D --> E[Streaming Ingestion]

    E --> F[Deduplication and DLQ]

    G[Settlement Providers] --> H[Settlement Files]

    H --> I[Input Validation]

    I --> J[Apache Spark]

    K[Bank Statements] --> L[MT940 Parsing]

    L --> J

    F --> M[Apache Iceberg]

    J --> M

    M --> N[Reconciliation Engine]

    N --> O[Fee and Settlement Validation]

    O --> P[WAP Quality Checks]

    P --> Q[Published Iceberg Data]

    Q --> R[Trino]

    R --> S[Metabase]
```

### Component responsibilities

| Component | Responsibility |
|---|---|
| Webhook producer | Publishes incoming payment events |
| Kafka / Redpanda | Provides distributed event streaming |
| Apache Avro | Defines structured event serialization |
| Schema validation | Checks event compatibility and schema evolution |
| Spark | Processes settlement and reconciliation workloads |
| Pandera | Validates incoming tabular data |
| Apache Iceberg | Stores transaction and reconciliation datasets |
| Project Nessie | Provides catalog references and branch management |
| MinIO | Provides S3-compatible object storage |
| Trino | Enables SQL-based analytical access |
| Metabase | Provides a visualization layer |
| Apache Airflow | Supports workflow orchestration |

---

## 4. Data Ingestion

The system uses separate ingestion paths for transaction events and settlement records.

### 4.1 Streaming ingestion — Payment webhooks

Payment gateway events are published to Kafka-compatible infrastructure.

The event processing path includes:

1. Receiving payment event records.
2. Serializing events using Avro.
3. Validating the event schema.
4. Processing transaction identifiers.
5. Detecting duplicate records.
6. Persisting accepted records.
7. Isolating undecodable records through a Dead Letter Queue.

Avro provides a structured serialization contract, helping maintain consistency between event producers and consumers.

Schema evolution checks help identify changes that could affect downstream processing.

**Important:** The repository contains a webhook signature-verification helper, but it is not currently integrated into the streaming ingestion path. Therefore, the ingestion pipeline should not be described as independently authenticating gateway webhook signatures.

### 4.2 Batch ingestion — Settlement records

Settlement records are loaded from provider files and validated before reconciliation.

The project includes normalized settlement handling for providers such as:

- Razorpay
- Cashfree
- PayU

The validation layer checks data structure, required fields, transaction identifiers, and record integrity.

Invalid records are separated for investigation rather than being treated as valid settlement entries.

### 4.3 Bank statement ingestion

Bank statement information provides independent evidence of the actual settlement credit.

The project includes MT940 statement processing to extract relevant transaction information for reconciliation.

This introduces a third verification point beyond the gateway and settlement provider records.

---

## 5. Reconciliation Workflow

The reconciliation process follows a sequence of ingestion, validation, matching, exception classification, and controlled publishing.

### Step 1 — Capture gateway transactions

Webhook events are processed and stored in the transaction dataset.

Transaction identifiers and event information are retained for downstream matching.

### Step 2 — Load settlement records

Settlement files are validated and transformed into a normalized structure.

Records that fail validation are quarantined for investigation.

### Step 3 — Calculate expected settlement

The expected net settlement is derived from the original transaction amount and the applicable merchant fee configuration.

### Step 4 — Match independent records

The reconciliation engine compares gateway transactions with settlement records and available bank statement evidence.

The matching process evaluates:

- Transaction identifiers.
- Original transaction amounts.
- Expected settlement amounts.
- Actual settlement amounts.
- Fee deductions.
- Currency consistency.
- Duplicate records.
- Refund and reversal information.
- Missing or delayed records.

### Step 5 — Classify discrepancies

Transactions are assigned reconciliation outcomes based on the available evidence.

Unresolved differences are retained as exceptions for investigation.

### Step 6 — Publish validated results

Reconciliation output is written through an isolated Iceberg branch and subjected to quality checks before publication.

This keeps incomplete reconciliation runs separate from the published dataset.

---

## 6. Fee Calculation

The expected settlement amount is calculated using integer-based paise arithmetic to avoid floating-point precision issues.

### Example

Assume a card transaction of ₹1,000 with:

- MDR: 2%
- GST on MDR: 18%

| Description | Calculation | Amount |
|---|---|---:|
| Original transaction | — | ₹1,000.00 |
| MDR | 2% of ₹1,000 | ₹20.00 |
| GST | 18% of ₹20 | ₹3.60 |
| Expected settlement | ₹1,000 − ₹20 − ₹3.60 | ₹976.40 |

### Integer arithmetic implementation

```python
fee_before_gst = (
    amount_paise * mdr_bps + 5000
) // 10000

gst_paise = (
    fee_before_gst * gst_bps + 5000
) // 10000

net_paise = (
    amount_paise - fee_before_gst - gst_paise
)
```

Here:

- `amount_paise` represents the original transaction amount in paise.
- `mdr_bps` represents the MDR rate in basis points.
- `gst_bps` represents the GST rate in basis points.
- `net_paise` represents the expected settlement amount.

The project also includes versioned rate-card handling, effective dates, and merchant-specific overrides.

---

## 7. Reconciliation Results

The reconciliation engine classifies transactions according to their processing and matching outcomes.

| Status | Description |
|---|---|
| `MATCHED` | Transaction and settlement satisfy the reconciliation conditions |
| `EXCEPTION_FEE_MISMATCH` | Actual settlement differs from the expected fee-adjusted amount |
| `EXCEPTION_MISSING_WEBHOOK` | Corresponding gateway event is unavailable |
| `EXCEPTION_MISSING_BANK_STATEMENT` | Independent bank statement evidence is unavailable |
| `EXCEPTION_DUPLICATE_SETTLEMENT` | Duplicate settlement record detected |
| `EXCEPTION_DUPLICATE_WEBHOOK` | Duplicate webhook event detected |
| `EXCEPTION_INVALID` | Record failed validation |
| `EXCEPTION_CURRENCY_MISMATCH` | Transaction currency information is inconsistent |
| `EXCEPTION_LATE_UNRESOLVED` | Transaction remains unresolved beyond the configured SLA |
| `EXCEPTION_REVERSAL` | Reversal-related discrepancy detected |
| `PENDING_RECONCILIATION` | Transaction is awaiting reconciliation |

These outcomes help separate successfully reconciled transactions from records requiring further investigation.

---

## 8. Data Quality and Reliability

Financial reconciliation requires consistent data processing, controlled failure handling, and traceable corrections.

The project incorporates the following mechanisms.

### Idempotent processing

Repeated batch processing uses Iceberg MERGE operations to avoid unnecessary duplicate transaction records.

### Schema validation

Avro-based event contracts and schema evolution checks help identify incompatible event changes.

### Duplicate detection

The ingestion and reconciliation paths include duplicate detection to identify repeated webhook and settlement records.

### Dead Letter Queue

Records that cannot be decoded are isolated for investigation and controlled replay.

### Input validation

Pandera and Pydantic validation help enforce data contracts and reject invalid input records.

### File integrity

A content-hash-based file registry supports duplicate file detection and processing traceability.

### PAN validation

The project includes an issuer-prefixed Luhn PAN guard at the batch boundary. Card numbers are not intended to enter the reconciliation pipeline; last-four and issuer information are used instead.

### Maker-checker corrections

Correction workflows require a reason and an approver.

Corrections are recorded through an append-only journal to preserve an audit trail.

---

## 9. Lakehouse and Data Publishing

Apache Iceberg provides the table storage layer for transaction and reconciliation data.

Project Nessie manages catalog references and supports isolated branches for controlled data publishing.

### Write-Audit-Publish (WAP)

The pipeline follows a WAP-style workflow:

1. Write the reconciliation output to an isolated branch.
2. Execute validation and quality checks.
3. Evaluate reconciliation and exception thresholds.
4. Publish the validated branch to the production reference.
5. Keep failed batches from becoming visible through the published reference.

This approach helps separate data processing from data publication.

### Why Apache Iceberg?

Iceberg provides table-level capabilities useful for analytical data pipelines:

- Transactional table operations.
- Schema evolution.
- Snapshot-based table history.
- MERGE operations.
- Metadata-based table management.

These capabilities support repeatable reconciliation workloads and controlled dataset updates.

---

## 10. Analytics and Querying

The published Iceberg datasets can be queried through Trino and exposed through Metabase.

This provides a SQL-based interface for investigating transaction outcomes and monitoring reconciliation results.

### Example analytical query

```sql
SELECT
    reconciliation_status,
    COUNT(*) AS transaction_count,
    SUM(amount_paise) / 100.0 AS total_amount_inr
FROM nessie.db.webhooks
GROUP BY reconciliation_status
ORDER BY transaction_count DESC;
```

This query provides a transaction count and aggregate amount for each reconciliation status.

The analytical layer can be used to investigate:

- Successfully reconciled transactions.
- Fee-related discrepancies.
- Missing transaction records.
- Duplicate events.
- Unresolved settlement differences.

---

## 11. Performance Evaluation

The project reports performance measurements using a financial transaction dataset containing approximately 13.3 million card transactions.

### Reported performance results

| Evaluation | Reported result |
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

The reported full end-to-end run processed approximately 12.6 million rows in around five minutes, including validation, reconciliation, and analytical mart generation.

**Interpreting the results:** The 94.71% figure represents the benchmark mix gate, while 89.98% represents the reported end-to-end reconciliation rate. These are different measurements and should not be interpreted as interchangeable accuracy metrics.

Performance depends on hardware, dataset characteristics, and execution configuration. The figures are project-reported measurements, not universal throughput guarantees.

---

## 12. Local Development Setup

The project provides a Docker Compose environment for its local infrastructure.

### Prerequisites

- Python 3.10–3.12
- Docker
- Docker Compose
- `uv` package manager
- Git

### Step 1 — Clone the repository

```bash
git clone https://github.com/abhinavpajith/-Payment-Reconciliation-System_APA.git

cd -Payment-Reconciliation-System_APA
```

### Step 2 — Configure environment variables

Create a local environment file:

```bash
cp .env.example .env
```

Set the required local configuration, including a strong `MINIO_ROOT_PASSWORD`.

Keep `.env` private and do not commit credentials or secrets.

### Step 3 — Install dependencies

Install the project dependencies using the committed lockfile:

```bash
uv sync --extra dev
```

This creates the project virtual environment and installs the development dependencies.

### Step 4 — Start local infrastructure

```bash
docker compose up -d
```

The Docker Compose configuration defines the following services:

- Redpanda
- MinIO
- Project Nessie
- Trino
- Metabase

### Step 5 — Wait for service readiness

```bash
make wait
```

### Step 6 — Run automated tests

```bash
make test
```

### Step 7 — Run the reconciliation pipeline

```bash
make pipeline DATE=2026-09-04
```

Replace the date with the required processing date.

**Local setup note:** The Compose configuration mounts Trino configuration files from `trino/`, while the Makefile references project directories such as `src/`, `tests/`, and `dags/`. Ensure these paths are present in your checkout before executing the corresponding commands.

---

## 13. Available Development Commands

The repository includes a Makefile for common development and validation tasks.

| Command | Purpose |
|---|---|
| `make help` | Display available commands |
| `make install` | Install dependencies using the UV lockfile |
| `make lock` | Refresh dependency lockfile |
| `make up` | Start Docker services |
| `make down` | Stop Docker services and remove volumes |
| `make wait` | Wait for local services to become ready |
| `make test` | Run unit tests |
| `make coverage` | Run tests with the configured coverage gate |
| `make integration` | Run integration tests |
| `make lint` | Run Ruff linting |
| `make format` | Format Python source files |
| `make typecheck` | Run MyPy type checking |
| `make accuracy` | Run the sample-mix performance check |
| `make regression` | Compare the mix result against its baseline |
| `make bench` | Run the full benchmark suite |
| `make regression-full` | Compare full benchmark results against the baseline |
| `make pipeline` | Execute the daily reconciliation pipeline |
| `make clean` | Remove Python cache files |

---

## 14. Cloud Infrastructure

The repository includes LocalStack-based infrastructure configuration for local testing of selected AWS-oriented workflows.

The cloud infrastructure configuration covers:

- Amazon S3-compatible object storage workflows.
- AWS Glue catalog integration.
- AWS KMS-related infrastructure.
- Storage lifecycle configuration.

LocalStack can be started alongside the primary Compose stack:

```bash
docker compose \
  -f docker-compose.yml \
  -f docker-compose.localstack.yml \
  up -d
```

This provides a local environment for testing infrastructure configuration without requiring a paid cloud deployment.

The primary supported environment remains local Docker Compose. The presence of infrastructure configuration should not be interpreted as evidence of a production AWS deployment.

---

## 15. Security Considerations

The project is designed as a local-first development environment, not as a production-hardened financial platform.

Important considerations:

- Local services use development-oriented credentials and configurations.
- Docker-published service ports are bound to loopback addresses.
- The local infrastructure does not provide TLS across all services.
- Webhook signature verification is implemented as a helper but is not wired into the current ingestion path.
- Sensitive transaction information requires appropriate protection, retention, and access controls before any shared deployment.
- Kafka authentication and schema-registry enforcement require explicit configuration where needed.
- Corrections and DLQ deletion operations require documented reasons and approval.

For vulnerability reporting and the complete security policy, see [SECURITY.md](SECURITY.md).

---

## 16. Project Scope

The project brings together several data engineering concepts within a financial reconciliation workflow.

### Implemented project areas

- Event-driven payment webhook ingestion.
- Avro-based event serialization.
- Schema validation and evolution handling.
- Settlement file validation.
- MT940 bank statement processing.
- Integer-based fee calculation.
- Spark-based reconciliation.
- Apache Iceberg table operations.
- Nessie branch-based data publishing.
- Duplicate detection and DLQ handling.
- Maker-checker correction workflows.
- Trino-based analytical querying.
- Metabase integration.
- Performance and regression evaluation.
- Docker-based local infrastructure.
- LocalStack-based cloud infrastructure testing.

### Deployment boundary

The project provides a local development and evaluation environment. It should not be represented as a production-ready payment platform or as a fully deployed cloud-native service.

---

## 17. License

This project is licensed under the **Creative Commons Attribution 4.0 International (CC BY 4.0)** license.

See [LICENSE](LICENSE) for the complete license terms.

Third-party-derived transaction datasets may have separate usage and redistribution restrictions. Refer to [SECURITY.md](SECURITY.md) for the documented data provenance and handling considerations.
