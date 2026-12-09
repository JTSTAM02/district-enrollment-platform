-- District Enrollment Platform
-- PostgreSQL Control Plane
-- Worker claiming, leases, recovery, and fencing tokens.
--
-- Reference script: execute individual sections as needed.
-- The demo statements assume the sample work items from Night 19 exist.

-- 1. Atomic job claim.
-- Change WORKER_A to the desired worker ID for each execution.

WITH next_work_item AS
(
    SELECT work_item_id
    FROM processing_work_items
    WHERE processing_status = 'PENDING'
    ORDER BY created_at
    FOR UPDATE SKIP LOCKED
    LIMIT 1
)
UPDATE processing_work_items AS p
SET
    processing_status = 'IN_PROGRESS',
    claimed_by = 'WORKER_A',
    attempt_count = attempt_count + 1,
    fencing_token = fencing_token + 1,
    started_at = CURRENT_TIMESTAMP,
    last_heartbeat_at = CURRENT_TIMESTAMP,
    lease_expires_at = CURRENT_TIMESTAMP + INTERVAL '5 minutes'
FROM next_work_item AS n
WHERE p.work_item_id = n.work_item_id
RETURNING p.*;

-- 2. Heartbeat / lease renewal.
-- A worker must provide its current fencing token.

UPDATE processing_work_items
SET
    last_heartbeat_at = CURRENT_TIMESTAMP,
    lease_expires_at = CURRENT_TIMESTAMP + INTERVAL '5 minutes'
WHERE work_item_id = 'REPLACE-WITH-WORK-ITEM-UUID'
  AND claimed_by = 'WORKER_A'
  AND fencing_token = 1
  AND processing_status = 'IN_PROGRESS';

-- 3. Simulate an expired lease.
-- Demo only: artificially expires Student 1042's lease.

UPDATE processing_work_items
SET lease_expires_at = CURRENT_TIMESTAMP - INTERVAL '1 minute'
WHERE student_id = 1042
  AND claimed_by = 'WORKER_A';

-- 4. Reclaim expired work.
-- A new worker receives an incremented fencing token.

UPDATE processing_work_items
SET
    claimed_by = 'WORKER_C',
    attempt_count = attempt_count + 1,
    fencing_token = fencing_token + 1,
    last_heartbeat_at = CURRENT_TIMESTAMP,
    lease_expires_at = CURRENT_TIMESTAMP + INTERVAL '5 minutes'
WHERE student_id = 1042
  AND processing_status = 'IN_PROGRESS'
  AND lease_expires_at < CURRENT_TIMESTAMP
RETURNING *;

-- 5. Reject a stale worker.
-- Worker A's old token (1) must not renew Worker C's lease (token 2).

UPDATE processing_work_items
SET
    last_heartbeat_at = CURRENT_TIMESTAMP,
    lease_expires_at = CURRENT_TIMESTAMP + INTERVAL '5 minutes'
WHERE student_id = 1042
  AND claimed_by = 'WORKER_A'
  AND fencing_token = 1
  AND processing_status = 'IN_PROGRESS';

-- Expected result: UPDATE 0.

-- 6. Inspect current queue ownership.

SELECT
    work_item_id,
    student_id,
    processing_status,
    claimed_by,
    attempt_count,
    fencing_token,
    lease_expires_at
FROM processing_work_items
ORDER BY student_id;
