# District Enrollment & Historical Assignment Platform

## Objective
Build a synthetic school-district data platform that produces accurate
current and historical enrollment reporting.

## Business priorities
- Historical school-assignment accuracy
- Auditable retroactive corrections
- Reliable incremental ingestion
- Reporting freshness within 15 minutes

## Architecture
- **Bronze:** Preserve source events, ingestion metadata, and rejected records.
- **Silver:** Validate identities and model bitemporal assignment history.
- **Gold:** Produce reporting-ready enrollment results.
- **Ops:** Track quality checks, reconciliation, and pipeline execution.

## Historical model
- **Valid time:** When an assignment applies in the real world.
- **System time:** When a version was recorded as current by the platform.
- **Retroactive corrections:** Correct business history while preserving prior system knowledge.

## Data
All project data is synthetic. No real student records should be committed.

## Status
- [x] Databricks workspace and Bronze tables created
- [x] Synthetic assignment events inserted
- [ ] Silver bitemporal history
- [ ] Gold reporting tables
- [ ] Data-quality and replay tests
