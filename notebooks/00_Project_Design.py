# Databricks notebook source
# MAGIC %md
# MAGIC
# MAGIC # District Enrollment & Historical Assignment Platform
# MAGIC
# MAGIC ## Objective
# MAGIC Build a synthetic school-district data platform that produces
# MAGIC accurate current and historical enrollment reporting.
# MAGIC
# MAGIC ## Business priorities
# MAGIC 1. Historical school-assignment accuracy
# MAGIC 2. Auditable retroactive corrections
# MAGIC 3. Reliable incremental ingestion
# MAGIC 4. Reporting freshness within 15 minutes
# MAGIC
# MAGIC ## Source systems
# MAGIC - Simulated student information system
# MAGIC - Students, schools, and school assignments
# MAGIC - Inserts, updates, and deletes
# MAGIC - Late-arriving and out-of-order changes
# MAGIC
# MAGIC ## Historical requirements
# MAGIC - Business time: when an assignment was actually effective
# MAGIC - System time: when the platform recorded each version
# MAGIC - Preserve prior versions for audit and reconstruction
# MAGIC
# MAGIC ## Reliability requirements
# MAGIC - Safe replay after pipeline failures
# MAGIC - Idempotent processing
# MAGIC - Data-quality checks and rejected-record handling
# MAGIC - Monitoring and reconciliation
# MAGIC
# MAGIC ## Scale strategy
# MAGIC Test progressively:
# MAGIC 1. 1,000 records
# MAGIC 2. 100,000 records
# MAGIC 3. 1 million records
# MAGIC 4. Larger volumes only if resources allow
# MAGIC
# MAGIC ## Architecture principles
# MAGIC - Separate raw ingestion from validated data
# MAGIC - Keep source identifiers separate from canonical student IDs
# MAGIC - Preserve source metadata and ingestion audit trails
# MAGIC - Measure performance before adding complexity
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC ## Assignment Identity and Change Processing
# MAGIC
# MAGIC ### Identity
# MAGIC - SourceAssignmentID identifies an assignment in the synthetic source.
# MAGIC - SourceStudentID identifies a student in the source system.
# MAGIC - CanonicalStudentID identifies the student in our platform.
# MAGIC - Source event identity and assignment identity are separate concepts.
# MAGIC - Real source key stability must be validated before production integration.
# MAGIC
# MAGIC ### Change processing
# MAGIC - Inserts create new source entities or assignments.
# MAGIC - Updates modify an existing source entity or assignment.
# MAGIC - Deletes are captured and interpreted according to source semantics.
# MAGIC - Repeated delivery of the same source change must be safe.
# MAGIC - Late-arriving corrections are applied using business-effective dates
# MAGIC   and preserved system-time history.
# MAGIC
# MAGIC ### Data quality and reconciliation
# MAGIC - Unknown student or school references are flagged.
# MAGIC - Ambiguous assignment identity is quarantined for investigation.
# MAGIC - Conflicting or overlapping assignment intervals are detected.
# MAGIC - Source-to-platform counts and change positions are reconciled.
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE SCHEMA IF NOT EXISTS bronze;
# MAGIC CREATE SCHEMA IF NOT EXISTS silver;
# MAGIC CREATE SCHEMA IF NOT EXISTS gold;
# MAGIC CREATE SCHEMA IF NOT EXISTS ops;
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS bronze.change_event (
# MAGIC     event_id           STRING NOT NULL,
# MAGIC     source_system      STRING NOT NULL,
# MAGIC     source_student_id  STRING,
# MAGIC     source_assignment_id STRING,
# MAGIC     source_school_id   STRING,
# MAGIC     operation          STRING NOT NULL,
# MAGIC     effective_from     DATE,
# MAGIC     effective_to       DATE,
# MAGIC     source_event_time  TIMESTAMP,
# MAGIC     source_sequence    BIGINT,
# MAGIC     batch_id           STRING NOT NULL,
# MAGIC     ingested_at        TIMESTAMP NOT NULL,
# MAGIC     payload            STRING
# MAGIC )
# MAGIC USING DELTA;

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS bronze.ingestion_batch (
# MAGIC     batch_id            STRING NOT NULL,
# MAGIC     source_system       STRING NOT NULL,
# MAGIC     batch_started_at    TIMESTAMP NOT NULL,
# MAGIC     batch_completed_at  TIMESTAMP,
# MAGIC     status              STRING NOT NULL,
# MAGIC     records_received    BIGINT,
# MAGIC     records_processed   BIGINT,
# MAGIC     records_rejected    BIGINT,
# MAGIC     source_position     STRING
# MAGIC )
# MAGIC USING DELTA;

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS bronze.rejected_record (
# MAGIC     rejection_id       STRING NOT NULL,
# MAGIC     event_id           STRING,
# MAGIC     batch_id           STRING NOT NULL,
# MAGIC     rejected_at        TIMESTAMP NOT NULL,
# MAGIC     rejection_reason   STRING NOT NULL,
# MAGIC     original_payload   STRING
# MAGIC )
# MAGIC USING DELTA;

# COMMAND ----------

# MAGIC %sql
# MAGIC show tables in bronze

# COMMAND ----------

# MAGIC %sql
# MAGIC describe detail bronze.change_event;
# MAGIC select current_catalog()

# COMMAND ----------

# MAGIC %sql
# MAGIC INSERT INTO bronze.change_event VALUES
# MAGIC (
# MAGIC   'EVT-001', 'InfiniteCampus-Sim',
# MAGIC   'STU-1001', 'ASN-001', 'SCH-A',
# MAGIC   'INSERT', DATE'2026-08-01', DATE'2026-09-05',
# MAGIC   TIMESTAMP'2026-08-01 08:00:00', 1,
# MAGIC   'BATCH-001', TIMESTAMP'2026-08-01 08:01:00',
# MAGIC   '{"note":"Initial assignment to School A"}'
# MAGIC ),
# MAGIC (
# MAGIC   'EVT-002', 'InfiniteCampus-Sim',
# MAGIC   'STU-1001', 'ASN-001', 'SCH-B',
# MAGIC   'UPDATE', DATE'2026-09-05', NULL,
# MAGIC   TIMESTAMP'2026-09-05 08:00:00', 2,
# MAGIC   'BATCH-001', TIMESTAMP'2026-09-05 08:01:00',
# MAGIC   '{"note":"Assignment changes to School B"}'
# MAGIC ),
# MAGIC (
# MAGIC   'EVT-003', 'InfiniteCampus-Sim',
# MAGIC   'STU-1001', 'ASN-001', 'SCH-B',
# MAGIC   'UPDATE', DATE'2026-09-03', NULL,
# MAGIC   TIMESTAMP'2026-10-15 10:00:00', 3,
# MAGIC   'BATCH-002', TIMESTAMP'2026-10-15 10:01:00',
# MAGIC   '{"note":"Retroactive correction: School B starts September 3"}'
# MAGIC );

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     event_id,
# MAGIC     source_assignment_id,
# MAGIC     source_school_id,
# MAGIC     operation,
# MAGIC     effective_from,
# MAGIC     effective_to,
# MAGIC     source_event_time,
# MAGIC     ingested_at
# MAGIC FROM bronze.change_event
# MAGIC ORDER BY ingested_at, event_id;

# COMMAND ----------

# MAGIC %sql
# MAGIC INSERT INTO bronze.ingestion_batch VALUES
# MAGIC (
# MAGIC   'BATCH-001',
# MAGIC   'InfiniteCampus-Sim',
# MAGIC   TIMESTAMP'2026-08-01 08:00:00',
# MAGIC   TIMESTAMP'2026-08-01 08:02:00',
# MAGIC   'SUCCEEDED',
# MAGIC   2, 2, 0,
# MAGIC   'SIM-SEQ-2'
# MAGIC ),
# MAGIC (
# MAGIC   'BATCH-002',
# MAGIC   'InfiniteCampus-Sim',
# MAGIC   TIMESTAMP'2026-10-15 10:00:00',
# MAGIC   TIMESTAMP'2026-10-15 10:02:00',
# MAGIC   'SUCCEEDED',
# MAGIC   1, 1, 0,
# MAGIC   'SIM-SEQ-3'
# MAGIC );

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM bronze.ingestion_batch
# MAGIC ORDER BY batch_started_at;