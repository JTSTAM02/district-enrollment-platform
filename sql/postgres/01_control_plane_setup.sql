-- District Enrollment Platform
-- PostgreSQL Control Plane
-- Run this script while connected to the district_control database.

-- 1. Create the processing work-item table
CREATE TABLE IF NOT EXISTS processing_work_items
(
    work_item_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),

    processing_run_id UUID NOT NULL,
    student_id BIGINT NOT NULL,

    processing_status VARCHAR(20) NOT NULL DEFAULT 'PENDING',
    attempt_count INTEGER NOT NULL DEFAULT 0,

    claimed_by VARCHAR(200),
    fencing_token BIGINT NOT NULL DEFAULT 0,

    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    started_at TIMESTAMPTZ,
    completed_at TIMESTAMPTZ,
    last_heartbeat_at TIMESTAMPTZ,
    lease_expires_at TIMESTAMPTZ,

    last_error TEXT,

    CONSTRAINT uq_processing_run_student
        UNIQUE (processing_run_id, student_id)
);

-- 2. Idempotently insert a work item.
-- Re-running this statement will not create a duplicate.
INSERT INTO processing_work_items
    (processing_run_id, student_id)
VALUES
    ('11111111-1111-1111-1111-111111111111', 1042)
ON CONFLICT (processing_run_id, student_id)
DO NOTHING;
