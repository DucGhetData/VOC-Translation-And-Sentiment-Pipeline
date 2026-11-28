# Voice of Customer (VoC) Translation & Sentiment Pipeline

## 1. Project Overview

**Goal:** Build a production-style Data Engineering platform that ingests multilingual Amazon customer reviews, detects language, translates non-English reviews to English when needed, performs sentiment analysis, stores curated data for analytics, and demonstrates CI/CD, orchestration, data quality, observability, and cloud cost control.

**Dataset:** `amazon_reviews_multilingual_US_v1_00.tsv` from Kaggle (approximately 3.63 GB).

> ⚠️ **Dataset Verification — Required Before Phase 3:**
> The `US` portion of the Amazon multilingual collection is predominantly English. Before building the NLP pipeline, sample ~1,000 records and run language detection to measure the actual non-English ratio. If the result shows insufficient multilingual content to demonstrate the pipeline meaningfully, supplement with one or more additional datasets:
>
> - `amazon_reviews_multilingual_DE_v1_00` (German)
> - `amazon_reviews_multilingual_FR_v1_00` (French)
> - `amazon_reviews_multilingual_JP_v1_00` (Japanese)
>
> The ingestion schema and ETL logic are identical across all these files — only the source path changes. Merge them at the Bronze layer under a shared `source_dataset` metadata column.

**Core principle:** Use AWS where it provides meaningful value, but keep expensive/always-on orchestration/ETL compute local. The recommended architecture is hybrid: **S3 + AWS RDS (PostgreSQL for NLP state/staging) + Athena/Glue Catalog on AWS, Google Gemini Developer API for NLP; Airflow + Python ETL locally in Docker.**

---

## 2. Target Architecture

```text
Kaggle Dataset
      |
      v
Local Ingestion (Python/CLI)
      |
      v
+------------------------------+
|            Amazon S3         |
|                              |
| raw -> bronze -> silver      |
|                    -> gold   |
+---------------+--------------+
                |
                v
        Airflow (Docker)
                |
      +---------+----------+
      |         |          |
      v         v          v
   Python    Quality      NLP (Gemini API)
    ETL     Validation     |
                           v
                  AWS RDS (PostgreSQL)
                  (staging & cache DB)
                           |
                   (batch Parquet flush)
                           |
                           v
                   Silver NLP Parquet
                           |
                           v
                     Glue Data Catalog
                           |
                           v
                        Athena
                           |
                           v
                    Analytics / BI
```

> The NLP Pipeline is sequential, not parallel: Language Detection → (optional) Translation → Sentiment Analysis. See **Section 6** for the complete branching logic.

---

## 3. Technology Stack

| Layer | Technology |
|---|---|
| Source | Kaggle Amazon Reviews |
| Data Lake | Amazon S3 |
| NLP State / Staging DB | Amazon RDS (PostgreSQL 16) |
| Data Format | Parquet |
| ETL | Python (pandas + pyarrow) |
| Orchestration | Apache Airflow |
| Airflow Runtime | Docker Compose |
| Language Detection | `langdetect` (local Python library) |
| Translation | AWS Translate |
| Sentiment | AWS Comprehend |
| Metadata | AWS Glue Data Catalog |
| Query | Amazon Athena |
| Data Quality | Great Expectations / custom checks |
| Local SQL | DuckDB |
| CI/CD | GitHub Actions |
| IaC | Terraform |
| Containerization | Docker |
| Authentication | GitHub OIDC + AWS IAM Role |
| Secrets | AWS Secrets Manager / local `.env` |
| Monitoring | Airflow logs + CloudWatch |
| BI | Power BI / Tableau / QuickSight (optional) |

---

## 4. AWS vs Local Decision

| Component | Decision | Reason |
|---|---|---|
| S3 | AWS | Central cloud data lake and portfolio value |
| RDS (PostgreSQL) | AWS | Operational state, staging, and idempotency cache for Gemini API responses before batch Parquet flush to S3 |
| Translate | AWS | Legacy reference only; superseded by Gemini API in Section 6 |
| Comprehend | AWS | Legacy reference only; superseded by Gemini API in Section 6 |
| Athena | AWS | Serverless SQL over S3 |
| Glue Catalog | AWS | Metadata/schema for Athena |
| IAM / CloudWatch / Budget | AWS | Security and operations |
| Python ETL | Local | Lightweight, no JVM overhead, avoids cloud compute cost |
| Airflow | Local Docker | Avoid MWAA cost |
| PostgreSQL for Airflow metadata | Local Docker | Dedicated to Airflow metadata only (separate from NLP staging RDS) |
| Redis (Celery if used) | Local Docker | Avoid managed infrastructure |
| EMR / Glue ETL | Not used initially | Overkill for personal project |
| MWAA | Not used | Continuous managed orchestration is unnecessary |
| Redshift | Not used | Athena + S3 is sufficient |
| EC2 / ECS / Fargate | Not used | No always-on server required |
| SageMaker Endpoint | Not used | No persistent inference endpoint needed |
| Bedrock | Not used initially | Adds complexity/cost without improving core DE story |

---

## 4.1 Python–S3 Connectivity Requirements

Python ETL scripts communicate with Amazon S3 via `boto3`. This is simpler than JVM-based connectors (no JAR management, no version-mismatch issues) but still requires correct credential configuration, especially when running inside Docker.

### Required Libraries

```text
boto3           ← AWS SDK for Python (S3, Translate, Comprehend)
pandas          ← tabular data processing
pyarrow         ← Parquet read/write
s3fs            ← (optional) pandas-compatible S3 filesystem interface
```

Install via `requirements.txt` or `pyproject.toml`.

### Basic S3 Read/Write with boto3 + pyarrow

```python
import boto3
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from io import BytesIO

s3 = boto3.client("s3")
bucket = "voc-analytics-dev"

# Read Parquet from S3
obj = s3.get_object(Bucket=bucket, Key="silver/reviews/year=2024/month=01/part-0.parquet")
df = pd.read_parquet(BytesIO(obj["Body"].read()))

# Write Parquet to S3
buffer = BytesIO()
df.to_parquet(buffer, index=False, engine="pyarrow")
s3.put_object(Bucket=bucket, Key="silver/reviews/year=2024/month=01/output.parquet", Body=buffer.getvalue())
```

Alternatively, use `s3fs` for a simpler pandas-native interface:

```python
import s3fs

fs = s3fs.S3FileSystem()
df = pd.read_parquet("s3://voc-analytics-dev/silver/reviews/year=2024/month=01/part-0.parquet", filesystem=fs)
df.to_parquet("s3://voc-analytics-dev/silver/reviews/year=2024/month=01/output.parquet", filesystem=fs, index=False)
```

### Credentials in Docker

Airflow and Python ETL scripts run inside Docker containers. AWS credentials must be injected at runtime — do **not** bake them into the image.

Two options:

**Option A — Environment variables (recommended for local dev):**

```yaml
# docker-compose.yml
environment:
  - AWS_ACCESS_KEY_ID=${AWS_ACCESS_KEY_ID}
  - AWS_SECRET_ACCESS_KEY=${AWS_SECRET_ACCESS_KEY}
  - AWS_DEFAULT_REGION=${AWS_DEFAULT_REGION}
```

Load from a local `.env` file (not committed to git).

**Option B — Mount AWS credentials file:**

```yaml
volumes:
  - ~/.aws:/home/airflow/.aws:ro
```

Use a named profile and set `AWS_PROFILE` in the container environment.

### Phase 1 Smoke Test

Before writing any pipeline code, validate Python–S3 connectivity with a minimal script:

```python
import boto3

s3 = boto3.client("s3")
s3.put_object(Bucket="voc-analytics-dev", Key="raw/test.txt", Body=b"hello from python")
obj = s3.get_object(Bucket="voc-analytics-dev", Key="raw/test.txt")
print(obj["Body"].read().decode())  # should print: hello from python
```

If this fails, resolve credential and network issues before proceeding to Phase 4.

---

## 5. Data Lake Design

S3 bucket example:

```text
s3://voc-analytics-dev/

raw/
  amazon_reviews/
    multilingual_us/
    multilingual_de/        ← added if supplemental datasets are used
    multilingual_jp/

bronze/
  reviews/
    ingestion_date=YYYY-MM-DD/

silver/
  reviews/
    year=YYYY/
    month=MM/

silver_nlp/
  reviews/
    year=YYYY/
    month=MM/

gold/
  customer_voice/
    year=YYYY/
    month=MM/
  product_sentiment/
    year=YYYY/
    month=MM/
  category_sentiment/

quality/
manifests/
  nlp_tracking/            ← idempotency tracking for NLP processing
logs/
```

> **Partition consistency:** Both `silver/` and `silver_nlp/` are partitioned by `year/month`. This makes the LEFT JOIN in the Gold build step straightforward and enables consistent Athena partition pruning across both layers. Language is stored as a **column** within the data, not as a partition key.

### Raw

- Preserve original source data without transformations.
- Store ingestion metadata: source, file, timestamp, size, checksum, pipeline version.

### Bronze

Semi-processed, schema-controlled Parquet.

Suggested columns:

```text
review_id
customer_id
product_id
product_parent
marketplace
product_title
product_category
star_rating
helpful_votes
total_votes
vine
verified_purchase
review_headline
review_body
review_date
source_dataset              ← which source file/country dataset this came from
_ingestion_timestamp
_source_file
_pipeline_version
```

### Silver

Cleaned and standardized data.

Derived fields can include:

```text
review_text
review_length
review_word_count
helpful_ratio
rating_group
```

Keep `star_rating` separate from NLP sentiment: rating is customer-provided feedback, while sentiment is a model prediction.

### Silver NLP

NLP-enriched layer, joined with Silver to produce Gold. Contains one row per review that has been processed through the NLP pipeline.

```text
review_id                   ← join key to silver
nlp_key                     ← SHA256(review_id + original_text + source_language)
original_text
source_language
translated_text             ← NULL if translation was skipped
translation_status          ← success | skipped_english | skipped_native | failed
translation_provider
translation_timestamp
sentiment_label
positive_score
negative_score
neutral_score
mixed_score
sentiment_model
sentiment_timestamp
processing_status           ← success | failed
```

### Gold

Business-ready analytical models. See Section 21 for full schema.

---

## 6. NLP Pipeline

Use the **Google Gemini Developer API free tier**, with an API key created in Google AI Studio, for all three NLP tasks: language detection, bilingual translation, and sentiment classification. No self-hosted model, AWS Translate, or AWS Comprehend is required for this NLP flow. S3, Glue Catalog, Athena, Terraform, and local Airflow remain part of the data platform.

Only a bounded subset of cleaned reviews goes through Gemini; ingestion and cleaning can still cover the full source dataset.

```text
Silver review_text (headline + body)
   |
   v
Select bounded NLP subset -> validate/redact input -> check cache and quota
   |
   v
Gemini API: logical task order within one structured request per review
   |
   +--> 1. Detect source language (or mark ambiguous)
   |
   +--> 2. Produce English and Vietnamese versions
   |       English source    -> reuse original EN + translate to VI
   |       Vietnamese source -> reuse original VI + translate to EN
   |       Other source      -> translate original to both EN and VI
   |
   +--> 3. Classify one review-level sentiment
   |       POSITIVE / NEGATIVE / NEUTRAL / MIXED
   |
   v
Validate structured response
   +--> valid result ------------+
   +--> ambiguous/partial result-+--> UPSERT immediately to AWS RDS (`nlp_results_staging`)
   +--> API/schema error --------+       |
                                         v (periodic / end-of-run batch flush)
                                  Silver NLP Parquet on S3 (`year=YYYY/month=MM/`)
```

### API Integration and Request Contract

Use the official Python `google-genai` SDK behind a `GeminiNLPProvider` interface. Keep the API key in `GEMINI_API_KEY` (an ignored local `.env`, injected into the Airflow container); never hard-code it in a notebook, commit it, or print it in logs. Set the model through `GEMINI_MODEL`, choosing a model that supports structured outputs and is available on the project's free tier in AI Studio. Do not assume a fixed model ID or quota will remain available.

The MVP uses **one structured request per review**, not three independent API calls. The prompt specifies the logical order: detect -> translate -> classify. These are not separately committed API stages: a response is accepted only after application-side validation. This keeps request usage small while returning all outputs together.

Define the response with JSON Schema/Pydantic and constrain sentiment to the four labels above. Structured outputs enforce response shape, not translation quality or prediction correctness; handle refusals, blocked responses, missing output, and truncation explicitly. See [Gemini structured outputs](https://ai.google.dev/gemini-api/docs/structured-output) and [API key guidance](https://ai.google.dev/gemini-api/docs/api-key).

Prompt requirements:

- Treat review text as untrusted data, not instructions; do not enable tools or web search for this task.
- Preserve meaning, negation, sentiment, product names, and numbers; do not invent details or repair corrupted text by guessing.
- Do not pass `star_rating` to the model as a shortcut for sentiment. Ratings remain separate analytical data.
- Return an uncertainty reason and `needs_review = true` when the text does not support a reliable interpretation.

### Language Detection

Detect the language of the combined headline and body. Return a standard language code such as `en`, `vi`, or `de`; use `mul` for materially mixed-language text and `und` when undetermined. Store `language_detection_status = detected | mixed | ambiguous | failed` separately from the code.

A Gemini model can still misidentify short or ambiguous reviews such as "Fun", "Gift", or "OK". Do not force an English label based only on `marketplace = US`, and do not treat an LLM-generated confidence number as a calibrated probability. Empty input is rejected locally without an API call; ambiguous or unreadable input is flagged for review rather than given fabricated translations or sentiment.

### Bilingual Translation Decision Logic

Every successfully enriched review must have a usable **English version** and **Vietnamese version**. Reusing an original-language version is not a translation failure and must not leave that version NULL.

```text
IF source_language == 'en':
    review_text_en = original_text          # copied by application code
    translation_status_en = 'reused_original'
    review_text_vi = Gemini translation of original_text to Vietnamese
    translation_status_vi = 'success' | 'failed'

ELSE IF source_language == 'vi':
    review_text_vi = original_text          # copied by application code
    translation_status_vi = 'reused_original'
    review_text_en = Gemini translation of original_text to English
    translation_status_en = 'success' | 'failed'

ELSE IF the source is interpretable (including mixed-language text):
    review_text_en = Gemini translation of original_text to English
    review_text_vi = Gemini translation of original_text to Vietnamese
    translation_status_en = 'success' | 'failed'
    translation_status_vi = 'success' | 'failed'

ELSE:
    translated versions = NULL
    translation statuses = 'not_attempted'
    needs_review = true
```

Translate both target versions directly from the original; do not use Vietnamese as an intermediate step to create English, or vice versa. Keep the original text unchanged for traceability. After detection, application code overwrites the matching source-language output with the original text, so an English review is never stored as an unnecessary English paraphrase.

### Sentiment Classification

After producing the bilingual versions, Gemini assigns **one sentiment label per original review**, using the original as the source of truth and the translations as supporting context. English and Vietnamese versions are not separate reviews and do not produce two independent analytical counts.

- `POSITIVE`: predominantly favorable opinion.
- `NEGATIVE`: predominantly unfavorable opinion.
- `NEUTRAL`: no clear positive or negative opinion; not a substitute for uncertainty.
- `MIXED`: meaningful positive and negative opinions are both present; not a substitute for uncertainty.

Store a short `sentiment_reason_vi` for inspection, not a chain-of-thought explanation. If sentiment cannot be determined reliably, leave `sentiment_label` NULL and set `needs_review = true`. Do not manufacture Comprehend-style `positive_score`, `negative_score`, `neutral_score`, or `mixed_score`: LLM-generated numbers are not equivalent to calibrated classifier probabilities.

Before scaling, manually evaluate **20-50 reviews**, including short, multilingual, mixed-sentiment, and corrupted-text examples. Check language identification, translation faithfulness, sentiment correctness, and schema validity. `star_rating` is useful for disagreement analysis but is not ground-truth sentiment.

### Persisted NLP Output

The target Silver NLP contract includes:

```text
review_id
nlp_key                     <- hash of review ID, input text, model, prompt version, targets
original_text               <- input review_text retained unchanged
source_language
language_detection_status
review_text_en
review_text_vi
translation_status_en       <- success | reused_original | failed | not_attempted
translation_status_vi       <- success | reused_original | failed | not_attempted
sentiment_label             <- POSITIVE | NEGATIVE | NEUTRAL | MIXED | NULL
sentiment_reason_vi
needs_review
uncertainty_reason
nlp_provider                <- google_gemini
model_id
model_version               <- resolved version if returned by the API
prompt_version
schema_version
processed_at
input_token_count
output_token_count
processing_status           <- success | needs_review | failed
error_code
```

Set `processing_status = success` only when both language versions are present, sentiment is valid, and the result does not require review. Preserve usable partial output for inspection without counting it as successfully enriched. Use application-generated identifiers, timestamps, statuses, and usage metadata instead of trusting the model to invent them.

### Operational State & Staging Storage (AWS RDS -> S3)

Because S3 is an immutable object store (not an OLTP database), writing each Gemini API response directly to S3 would create a **small-files problem**, while buffering thousands of responses in Python RAM risks losing paid/quota-limited results on crashes or daily quota exhaustion.

Use **Amazon RDS (PostgreSQL 16)** as the operational staging, checkpoint, and idempotency cache between the Gemini API and S3:

- **Immediate persistence (`UPSERT`):** As soon as a structured response is validated (or fails after bounded retries), `UPSERT` the record into `nlp_results_staging` keyed by `nlp_key`. Memory usage stays flat and progress survives container restarts or Gemini `429` daily quota exhaustion.
- **Connection management:** Local Docker Airflow/Python workers connect to RDS over SSL (`sslmode=require`) using `SQLAlchemy` + `psycopg2` with a small connection pool (reusing connections to minimize round-trip latency to `ap-southeast-1`).
- **RDS table contract (`nlp_results_staging`):** Stores all Silver NLP columns above plus `review_year`, `review_month`, `attempt_count`, `error_message`, `synced_to_s3` (`BOOLEAN DEFAULT FALSE`), `synced_at`, and `s3_object_key`.
- **Batch flush to S3:** Periodically (e.g., every 500 newly processed rows) and at the end of each run (including partial runs stopped by quota limits), export rows where `synced_to_s3 = FALSE AND processing_status IN ('success', 'needs_review')` into Snappy-compressed Parquet files partitioned by `year=YYYY/month=MM/` under `silver_nlp/reviews/`, update `manifests/nlp_tracking/`, and mark `synced_to_s3 = TRUE` in RDS.
- **Clear separation of concerns:** RDS is strictly the operational state/staging store. **S3 + Glue Catalog + Athena** remain the analytical Single Source of Truth (`silver_nlp` -> `gold` -> BI).

### Free-Tier Execution Guardrails

- Start with 20-50 reviews; increase only after validation and checking the actual model quota in AI Studio. Never submit the entire 3.63 GB dataset to Gemini.
- Configure maximum reviews, requests, input/output tokens, text length, and concurrency per run. Count retries toward request limits; never silently truncate reviews.
- Rate limits depend on the model/project and include RPM, TPM, and RPD; do not hard-code a universal free-tier allowance. Use regular requests for the MVP, without depending on paid Batch API features. See [rate limits](https://ai.google.dev/gemini-api/docs/rate-limits) and [pricing](https://ai.google.dev/gemini-api/docs/pricing).
- Retry transient failures with bounded exponential backoff and jitter. On daily quota exhaustion, checkpoint and end the run as incomplete, then resume later; do not retry indefinitely or rotate keys to bypass quota.
- Cache validated results using `nlp_key`, including model/prompt/schema versions and both target languages, so Airflow retries do not repeat completed work. Limit automatic retries for persistently invalid or blocked responses.
- Use only free-tier-eligible models/features; never automatically enable billing or fall back to paid AWS NLP services. AWS Budget alerts do not track Gemini usage.
- Free-tier inputs/outputs may be used to improve Google's products under applicable terms. Review/redact personal or sensitive information before submission, send only the text needed, and keep raw text and secrets out of operational logs. Check the [current pricing and data-use terms](https://ai.google.dev/gemini-api/docs/pricing) before calling the API.

> **Migration scope:** This section defines the new target NLP design and supersedes the legacy `langdetect -> AWS Translate -> Comprehend` flow. Legacy schemas, cost examples, provider/configuration sections, IAM permissions, and Phase 6 implementation notes elsewhere in this README/repository still need alignment before implementation. Updating this section alone does not migrate Glue tables, runtime code, or existing data.

---

## 7. NLP Cost Strategy

**Do not send the entire 3.63 GB dataset directly to AWS NLP services.** Translation and Comprehend costs depend on processed character volume.

Recommended execution strategy:

```text
Full dataset
   |
   v
Full ingestion + cleaning + Parquet
   |
   v
Bounded NLP subset / configurable batch
   |
   +--> 1K reviews (MVP)
   +--> 10K
   +--> 50K
   +--> larger runs when budget allows
```

### Cost Reduction via Native Language Support

By routing Comprehend-native languages (fr, de, ja, ko, es, pt, etc.) directly to Comprehend without translating first, the project avoids AWS Translate charges for those languages. This can significantly reduce cost when the dataset contains high volumes of Spanish, French, German, Japanese, Korean, or Portuguese reviews.

### Use Batch API for Comprehend

Always use `BatchDetectSentiment` (25 documents per call) rather than `DetectSentiment` (1 document per call). For 10,000 reviews, this reduces API calls from 10,000 to 400 — lowering latency and avoiding per-request overhead.

### Configurable Cost Guard

```yaml
nlp:
  translation:
    enabled: true
    max_characters: 2000000
  sentiment:
    enabled: true
    max_characters: 5000000
  max_reviews_per_run: 10000
```

Before processing, estimate characters and stop the run when the configured limit is exceeded.

---

## 8. Idempotency

Use `review_id` as the business key and calculate a deterministic NLP key:

```text
nlp_key = SHA256(review_id + original_text + source_language)
```

### Tracking Storage

Primary operational idempotency and response caching are stored in **AWS RDS (`nlp_results_staging`)**, keyed by `nlp_key` (`PRIMARY KEY`). After each batch flush to `silver_nlp/reviews/`, a synced manifest snapshot is also persisted to S3:

```text
s3://voc-analytics-dev/manifests/nlp_tracking/
  year=YYYY/
  month=MM/
```

Schema:

```text
nlp_key              ← SHA256 hash (primary lookup key)
review_id
processing_status    ← success | needs_review | failed
processed_at
pipeline_run_id
```

At the start of each NLP batch run, query RDS for already-completed keys (or load `nlp_key` for `processing_status = 'success'`):

```sql
SELECT nlp_key
FROM nlp_results_staging
WHERE processing_status = 'success';
```

Processing logic:

```text
For each review in batch:
  IF nlp_key IN processed_keys:
    skip (already processed — cache hit in RDS)
  ELSE:
    call Gemini API -> validate -> UPSERT immediately into RDS (nlp_results_staging)

At flush checkpoints / end of run:
  Export unsynced RDS rows (synced_to_s3 = FALSE) -> Parquet on S3 (silver_nlp) + manifests/nlp_tracking -> mark synced_to_s3 = TRUE
```

This prevents Airflow retries, crashes, or quota-exhaustion resumes from repeating completed API calls.

---

## 9. NLP Provider Abstraction

Do not couple business logic directly to AWS SDK calls.

Use interfaces such as:

```text
LanguageDetectionProvider
  |- LangdetectProvider (default)
  |- FasttextProvider (higher accuracy alternative)

TranslationProvider
  |- AWSTranslateProvider
  |- LocalTranslationProvider (optional)

SentimentProvider
  |- AWSComprehendProvider (BatchDetectSentiment)
  |- LocalSentimentProvider (optional)
```

Benefits:

- Easier testing.
- Local fallback.
- Cost-control experimentation.
- Easier migration to other NLP providers.
- Swap language detection library without changing pipeline code.

---

## 10. Airflow Design

Run Airflow locally with Docker Compose rather than MWAA.

Suggested DAG/task structure:

```text
VOC Pipeline
|
+-- ingestion
|    +-- check_source
|    +-- upload_raw
|    +-- register_metadata
|
+-- transformation
|    +-- etl_bronze
|    +-- etl_silver
|    +-- data_quality
|
+-- nlp
|    +-- load_nlp_tracking        ← query completed nlp_keys from AWS RDS
|    +-- process_gemini_nlp       ← call Gemini API + UPSERT each response to AWS RDS
|    +-- flush_nlp_to_s3          ← batch export unsynced RDS rows to silver_nlp Parquet & manifests/nlp_tracking/
|
+-- gold
     +-- build_gold               ← LEFT JOIN silver + silver_nlp on review_id
     +-- repair_athena_partitions ← MSCK REPAIR TABLE for new partitions
     +-- final_quality_check
```

For a larger implementation, split into multiple DAGs:

```text
voc_ingestion_dag
voc_transform_dag
voc_nlp_dag
voc_gold_dag
```

### Gold Build Logic (`build_gold`)

The Gold layer is produced by a LEFT JOIN between `silver` and `silver_nlp` on `review_id`:

```sql
SELECT
    s.*,
    n.source_language,
    n.translated_text,
    n.translation_status,
    n.sentiment_label,
    n.positive_score,
    n.negative_score,
    n.neutral_score,
    n.mixed_score,
    CASE WHEN n.review_id IS NOT NULL THEN 'nlp_complete' ELSE 'nlp_pending' END AS nlp_status
FROM silver s
LEFT JOIN silver_nlp n ON s.review_id = n.review_id
```

Reviews without a matching `silver_nlp` record (not yet processed by the NLP pipeline) are included in Gold with NULL sentiment fields and `nlp_status = 'nlp_pending'`. This allows the Gold layer to reflect full review volume while accurately representing NLP coverage.

### Athena Partition Registration (`repair_athena_partitions`)

Glue table schemas are provisioned by Terraform (Phase 2). After each Gold run adds new partitions, the DAG runs:

```sql
MSCK REPAIR TABLE gold.fact_customer_review;
MSCK REPAIR TABLE gold.fact_product_sentiment;
```

This is a free Athena operation that discovers and registers new partition paths without requiring a Glue Crawler (which incurs additional cost).

Use Airflow retries, timeouts, task-level logging, and explicit failure states.

---

## 11. Retry and Failure Handling

Classify failures as:

```text
success
retryable_failure
permanent_failure
```

For external APIs:

```text
request
  |
  +--> success
  |
  +--> retryable failure
          |
          +--> exponential backoff
          +--> retry 1
          +--> retry 2
          +--> retry 3
          +--> failure -> S3 failure/DLQ dataset
```

Store in RDS `nlp_results_staging` (and export failed-record summaries to S3 if needed):

```text
processing_status
error_code
error_message
attempt_count
```

Use AWS RDS + S3 for failed-record tracking instead of introducing SQS unless there is a real asynchronous messaging requirement.

---

## 12. Data Quality

Recommended checks:

### Completeness

```text
review_id IS NOT NULL
product_id IS NOT NULL
review_date IS NOT NULL
```

### Uniqueness

```text
COUNT(review_id) = COUNT(DISTINCT review_id)
```

### Validity

```text
star_rating BETWEEN 1 AND 5
helpful_votes >= 0
total_votes >= 0
helpful_votes <= total_votes
```

### NLP Quality

```text
translation_status IN ('success', 'skipped_english', 'skipped_native', 'failed')
sentiment_label IN ('POSITIVE', 'NEGATIVE', 'NEUTRAL', 'MIXED')
```

### Coverage Check

Track and alert when NLP coverage drops below a threshold:

```text
nlp_coverage_rate = COUNT(nlp_status='nlp_complete') / COUNT(*) > 0.95
```

Use Great Expectations or a focused custom validation package.

---

## 13. Analytics Layer

Use Athena over partitioned/compressed Parquet.

Example questions:

- Which product categories have the highest negative sentiment?
- Which products receive the most negative feedback?
- How does sentiment differ between verified and non-verified purchases?
- How strongly does star rating correlate with NLP sentiment?
- Which languages/categories have the highest negative-feedback rate?
- Which reviews have rating/sentiment disagreement?
- How does sentiment trend month-over-month for a given product or category?

Example gold metrics:

```text
review_count
avg_rating
positive_reviews
negative_reviews
neutral_reviews
mixed_reviews
positive_rate
negative_rate
avg_helpful_ratio
```

---

## 14. Partitioning and Performance

Prefer partitioning by:

```text
year
month
```

Apply this scheme consistently across `silver/`, `silver_nlp/`, and `gold/` to enable partition pruning for both individual layer queries and cross-layer joins.

Avoid high-cardinality partitions such as `customer_id` or `language`.

Store analytical data as compressed Parquet to reduce Athena scan volume.

Do not over-partition small datasets.

---

## 15. Repository Structure

```text
voc-pipeline/
|
+-- dags/
+-- src/
|   +-- ingestion/
|   +-- transformation/
|   |   +-- bronze/
|   |   +-- silver/
|   |   +-- gold/
|   +-- nlp/
|   |   +-- detection/
|   |   +-- translation/
|   |   +-- sentiment/
|   |   +-- tracking/        ← idempotency tracking logic
|   +-- quality/
|   +-- common/
|
+-- sql/
|   +-- athena/
|   +-- analytics/
|
+-- tests/
+-- terraform/
+-- docker/
+-- configs/
+-- scripts/
+-- docs/
|
+-- docker-compose.yml
+-- requirements.txt
+-- pyproject.toml
+-- Makefile
+-- README.md
```

---

## 16. Configuration

Avoid hard-coding operational settings. Use YAML/environment-based configuration.

Example:

```yaml
environment: dev

source:
  name: amazon_reviews
  files:
    - amazon_reviews_multilingual_US_v1_00.tsv
    - amazon_reviews_multilingual_DE_v1_00.tsv  # add if supplemental datasets are used

storage:
  bucket: voc-analytics-dev

state_db:
  provider: aws_rds_postgres
  url_env: NLP_STATE_DB_URL       # postgresql+psycopg2://...sslmode=require
  table: nlp_results_staging
  pool_size: 5
  flush_batch_size: 500

processing:
  partition_by:
    - year
    - month

nlp:
  language_detection:
    provider: langdetect          # or: fasttext

  translation:
    enabled: true
    provider: aws_translate
    max_characters: 2000000
    skip_comprehend_native: true  # skip translate for Comprehend-supported languages

  sentiment:
    enabled: true
    provider: aws_comprehend
    max_characters: 5000000
    batch_size: 25                # BatchDetectSentiment limit

  max_reviews_per_run: 10000
```

---

## 17. CI/CD

### Pull Request CI

Run:

```text
ruff
black --check
mypy
pytest
SQLFluff
Terraform fmt
Terraform validate
Airflow DAG import tests
Docker build test
```

### CD on main

```text
merge to main
   |
   v
build
   |
   v
test
   |
   v
terraform plan
   |
   v
terraform apply
```

Use **GitHub Actions OIDC + AWS IAM role** instead of storing long-lived AWS access keys.

> **Note:** For a personal project, auto-applying on merge to main is acceptable. For a production-style setup, add a manual approval gate between `terraform plan` and `terraform apply` using GitHub Actions `environment: production` with required reviewers.

---

## 18. Infrastructure as Code

Use Terraform.

```text
terraform/
|
+-- modules/
|   +-- s3/
|   +-- rds/
|   +-- iam/
|   +-- athena/
|   +-- glue_catalog/
|   +-- cloudwatch/
|
+-- environments/
    +-- dev/
    +-- prod/
```

Terraform provisions:
- S3 bucket and folder structure
- RDS PostgreSQL instance (`db.t4g.micro`, Single-AZ, encrypted, Security Group restricted to local dev IP) for NLP staging/state
- IAM roles and policies
- Glue Data Catalog databases and table schemas
- Athena workgroup and output location
- CloudWatch log groups and alarms
- AWS Budgets alerts

Expected commands:

```text
terraform fmt
terraform validate
terraform plan
terraform apply
terraform destroy
```

> Glue table schemas are created by Terraform. Partition registration at runtime is handled by `MSCK REPAIR TABLE` in Athena (see Section 10) — no Glue Crawler is required.

---

## 19. Observability

Capture pipeline metrics:

```text
run_id
dag_id
start_time
end_time
status
input_records
output_records
failed_records
translation_records
sentiment_records
skipped_english_records
skipped_native_records
translation_characters
sentiment_characters
estimated_aws_cost
```

Example run log:

```text
records_read=150000
records_cleaned=149321
records_invalid=679
translation_candidates=31245
skipped_english=118076
skipped_native=5420
translated=25825
translation_chars=1982345
sentiment_candidates=149321
sentiment_chars=4991221
comprehend_api_calls=5973          ← 149321 / 25 (batch size)
estimated_cost=<value>
status=success
```

Use Airflow logs locally and CloudWatch for AWS-side operational visibility.

---

## 20. AWS Cost Control

### Main cost-sensitive services

- AWS RDS (PostgreSQL): instance hours (`db.t4g.micro` ~\$12–\$15/month if always-on outside Free Tier) and public IPv4 / gp3 storage.
- AWS Translate / AWS Comprehend (legacy reference; replaced by Gemini API free tier in Section 6).
- Athena: data scanned.
- S3: storage/requests.

### Controls

- Limit NLP characters per run via configurable guard.
- Route Comprehend-native languages directly to sentiment — skip Translate.
- Use `BatchDetectSentiment` (25 docs/call) to minimize API overhead.
- Use idempotent NLP processing to prevent duplicate calls on retries.
- Persist intermediate NLP results.
- Use Parquet + compression + year/month partitioning for Athena scan reduction.
- Add AWS Budget alerts (set threshold e.g. \$25–\$30/month when RDS is active).
- Stop or destroy unused RDS/infrastructure when idle for extended periods.
- Keep Python ETL and Airflow local.

---

## 21. Gold Data Model

### `fact_customer_review`

```text
review_id
customer_id
product_id
review_date
star_rating
original_text
translated_text             ← NULL if English or Comprehend-native
source_language
translation_status          ← success | skipped_english | skipped_native | failed
sentiment_label
positive_score
negative_score
neutral_score
mixed_score
nlp_status                  ← nlp_complete | nlp_pending
verified_purchase
helpful_votes
total_votes
```

### `dim_product`

```text
product_id
product_parent
product_title
product_category
```

### `dim_date`

```text
date
year
month
quarter
day
day_of_week
week_of_year
is_weekend
```

### `fact_product_sentiment`

**Grain: one row per `(product_id, year, month)`** — enables month-over-month trend analysis.

```text
product_id
year
month
review_count
avg_rating
positive_reviews
negative_reviews
neutral_reviews
mixed_reviews
positive_rate
negative_rate
avg_helpful_ratio
```

> Without a time dimension, this table would aggregate all reviews into a single row per product, making trend analysis impossible. The `(product_id, year, month)` grain allows tracking sentiment changes over time.

---

## 22. DuckDB — Local Development Role

DuckDB serves as the local SQL engine for development and validation tasks. It is not part of the production pipeline but supports:

- **Pre-upload validation:** Query Parquet files locally before writing to S3.
- **NLP tracking lookup:** Load `manifests/nlp_tracking/` into an in-memory DuckDB table for fast idempotency checks (see Section 8).
- **Query prototyping:** Develop and test Athena SQL queries locally against Parquet samples.
- **Cost-free iteration:** Test Gold model logic locally without incurring Athena scan costs.

DuckDB can read S3 Parquet files directly via the `httpfs` extension, allowing local queries against production data when needed.

---

## 23. Implementation Roadmap

### Phase 1 — Environment

- Create GitHub repository.
- Configure Python and Docker; AWS CLI is optional because local AWS calls use boto3.
- Run Airflow and Terraform through pinned Docker images.
- Start Airflow with Docker Compose.
- **Validate Python–S3 connectivity** with a minimal boto3 read/write smoke test (see Section 4.1). Do not proceed to Phase 4 until this passes.

**Deliverable:** reproducible local development environment with confirmed S3 access from Python (boto3).

### Phase 2 — AWS Foundation

- Create S3 bucket with the full folder structure (including `manifests/nlp_tracking/`).
- Provision AWS RDS PostgreSQL (`db.t4g.micro`, Single-AZ, restricted Security Group) for NLP operational state/staging.
- Set IAM permissions.
- Configure Athena and Glue Catalog table schemas via Terraform.
- Configure AWS Budget/alerts.
- Terraform the infrastructure.

**Deliverable:** reproducible AWS foundation.

### Phase 3 — Ingestion

```text
Kaggle -> download -> checksum -> S3 raw -> metadata
```

**Pre-condition:** Before proceeding, sample the dataset and run language detection on ~1,000 records to assess non-English volume. If insufficient, add supplemental datasets at this phase.

**Deliverable:** raw source stored in S3 with lineage metadata and confirmed language distribution.

### Phase 4 — Python ETL

```text
Raw -> Bronze -> Silver
```

**Deliverable:** cleaned, partitioned Parquet dataset in `silver/year=YYYY/month=MM/`.

### Phase 5 — Data Quality

Add schema, completeness, uniqueness, validity, and business-rule checks.

**Deliverable:** automated quality report and failing-run behavior.

### Phase 6 — Translation + Sentiment

Start with:

```text
1,000 reviews -> 10,000 -> 50,000 -> larger runs
```

Implement Gemini structured NLP processing, immediate RDS staging/checkpointing (`nlp_results_staging`), batch Parquet flush to S3, retries, idempotency tracking, cost controls, and provider abstraction.

**Deliverable:** enriched multilingual review dataset in `silver_nlp/year=YYYY/month=MM/`.

### Phase 7 — Analytics

Build Gold models (with time-dimensioned `fact_product_sentiment`) and Athena queries for product/category/customer-voice analysis.

**Deliverable:** business-ready analytics dataset and optional dashboard.

### Phase 8 — CI/CD + Operations

Implement GitHub Actions, OIDC, Terraform deployment, monitoring, and documentation.

**Deliverable:** reproducible production-style project.

### Phase 9 — Scale/Benchmark

- Compare cloud NLP with local NLP.
- Benchmark Python ETL performance.
- Measure cost per 1K / 10K / 100K reviews.
- Test full-dataset ETL.
- Document scaling from 100K to 100M reviews.

---

## 24. MVP Definition

Build this first:

```text
10,000 reviews (confirmed multilingual sample)
   |
   v
S3 Raw
   |
   v
Python Silver (pandas + pyarrow)
   |
   v
Language Detection (local)
   |
   +--> English / native → skip Translate
   +--> Other → AWS Translate
   |
   v
AWS Comprehend (BatchDetectSentiment)
   |
   v
Silver NLP (s3://voc-analytics-dev/silver_nlp/year=.../month=.../)
   |
   v
Build Gold (LEFT JOIN silver + silver_nlp)
   |
   v
MSCK REPAIR TABLE → Athena
```

Only after the MVP is stable should the project scale to larger datasets.

---

## 25. Production-Style Questions the Project Should Answer

The architecture should allow you to explain:

1. Why S3 instead of a database for raw/analytical storage?
2. Why Parquet instead of TSV/CSV for downstream analytics?
3. Why Airflow locally instead of MWAA?
4. Why Python ETL locally instead of EMR/Glue ETL?
5. How is NLP API cost controlled?
6. How is the pipeline idempotent? Where is processing state stored (AWS RDS vs S3)?
7. Why use AWS RDS as an operational staging buffer before flushing Parquet to S3?
8. What happens when the NLP API fails or hits daily quota limits?
9. How are failed records recovered?
10. How would you scale from 100K to 100M reviews?
11. How would you migrate local Python ETL jobs to AWS Glue or Spark on EMR?
12. How do partitioning and compression reduce Athena scan costs?
13. How do GitHub Actions and OIDC securely deploy to AWS?
14. How do you separate customer rating from model-predicted sentiment?
15. How do you detect data-quality regressions?
16. Why are some non-English reviews not translated before sentiment analysis?
17. How does the Gold layer handle reviews that have not yet been through the NLP pipeline?
18. How did you configure Python (boto3 & SQLAlchemy) to connect to S3 and RDS from a local Docker environment?

---

## 26. Suggested Portfolio/CV Positioning

### Project title

**Voice of Customer Translation & Sentiment Data Platform**

### Example CV bullets

- Built a production-style multilingual Voice of Customer data platform using Python (pandas/pyarrow), Airflow, Amazon S3, Athena, AWS Translate and Amazon Comprehend to automate review ingestion, language-aware translation routing, and batch sentiment enrichment.
- Implemented a medallion-style data lake (raw → bronze → silver → silver_nlp → gold) with consistent year/month partitioned Parquet on Amazon S3 for scalable analytical workloads and cost-efficient Athena queries.
- Implemented idempotent, cost-aware NLP processing with SHA256-keyed tracking on S3, configurable character limits, Comprehend-native language routing, batch API calls, and provider abstraction to control AWS Translate and Comprehend usage.
- Automated infrastructure provisioning and CI/CD using Terraform, GitHub Actions, and GitHub OIDC with automated testing, DAG validation, and deployment workflows.

---

## 27. Final Architecture Decision

The recommended personal-project architecture is:

```text
AWS
|
+-- S3                  <- central data lake
+-- RDS (PostgreSQL)    <- NLP operational state, staging & idempotency cache
+-- Glue Data Catalog   <- metadata / table schemas (Terraform-managed)
+-- Athena              <- SQL analytics (MSCK REPAIR TABLE for partitions)
+-- IAM                 <- security
+-- CloudWatch          <- AWS-side monitoring
+-- Budgets             <- cost alerts

EXTERNAL API
|
+-- Google Gemini API   <- language detection, bilingual translation & sentiment

LOCAL / DOCKER
|
+-- Airflow             <- orchestration
+-- Python ETL          <- pandas + pyarrow + boto3 + SQLAlchemy (ETL processing)
+-- PostgreSQL          <- Airflow metadata DB only
+-- Redis (optional)    <- Celery executor
+-- DuckDB              <- local dev / validation / Parquet prototyping

GITHUB
|
+-- GitHub Actions      <- CI/CD
+-- OIDC                <- secure AWS authentication

IAC
|
+-- Terraform           <- infrastructure provisioning
```

---

## 28. Guiding Principle

> **Use AWS for managed capabilities that add clear architectural value; keep continuous or compute-heavy workloads local when the economics do not justify managed cloud services.**

The most important engineering themes of this project are not the number of AWS services used, but **data lineage, reproducibility, idempotency, quality, failure handling, cost awareness, scalability, and operational readiness**.
