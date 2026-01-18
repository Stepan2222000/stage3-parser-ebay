"""
SQL queries for photo_eb.
Isolates DB access for easier replacement.
"""

# === PROXIES ===
PROXY_SELECT_AVAILABLE = """
SELECT id, proxy_string, cloudflare_fail_count
FROM proxies
WHERE is_active = FALSE
  AND (is_frozen = FALSE OR frozen_until < NOW())
ORDER BY last_used ASC NULLS FIRST, cloudflare_fail_count ASC
LIMIT 1
FOR UPDATE SKIP LOCKED
"""

PROXY_MARK_ACTIVE = """
UPDATE proxies
SET is_active = TRUE,
    worker_id = $1,
    server_id = $2,
    last_used = NOW(),
    is_frozen = FALSE,
    frozen_until = NULL
WHERE id = $3
"""

PROXY_RELEASE = """
UPDATE proxies
SET is_active = FALSE,
    worker_id = NULL,
    server_id = NULL
WHERE id = $1
"""

PROXY_FREEZE = """
UPDATE proxies
SET is_frozen = TRUE,
    frozen_until = $1,
    is_active = FALSE,
    worker_id = NULL,
    server_id = NULL,
    cloudflare_fail_count = 0
WHERE id = $2
"""

PROXY_INCREMENT_CF_FAIL = """
UPDATE proxies
SET cloudflare_fail_count = cloudflare_fail_count + 1
WHERE id = $1
RETURNING cloudflare_fail_count
"""

PROXY_RESET_CF_FAIL = """
UPDATE proxies
SET cloudflare_fail_count = 0
WHERE id = $1
"""

PROXY_STATS = """
SELECT
    COUNT(*) as total,
    COUNT(*) FILTER (WHERE is_active = TRUE) as active,
    COUNT(*) FILTER (WHERE is_frozen = TRUE AND frozen_until > NOW()) as frozen,
    COUNT(*) FILTER (
        WHERE is_active = FALSE
        AND (is_frozen = FALSE OR frozen_until < NOW())
    ) as available
FROM proxies
"""

PROXY_CLEANUP_BY_SERVER = """
UPDATE proxies
SET is_active = FALSE,
    worker_id = NULL,
    server_id = NULL
WHERE is_active = TRUE
  AND server_id = $1
"""

PROXY_CLEANUP_OLD = """
UPDATE proxies
SET is_active = FALSE,
    worker_id = NULL,
    server_id = NULL
WHERE is_active = TRUE
  AND last_used < NOW() - INTERVAL '5 minutes'
"""

PROXY_SELECT_ALL = """
SELECT id, proxy_string, is_active, is_frozen, frozen_until,
       cloudflare_fail_count, worker_id, server_id, last_used
FROM proxies
ORDER BY id
"""

# === LISTING TASKS ===
LISTING_ACQUIRE = """
SELECT id, item_id, retry_count
FROM listing_tasks
WHERE status = 'pending' AND retry_count < 6
ORDER BY created_at ASC
LIMIT 1
FOR UPDATE SKIP LOCKED
"""

LISTING_MARK_IN_PROGRESS = """
UPDATE listing_tasks
SET status = 'in_progress',
    worker_id = $1,
    server_id = $2,
    updated_at = NOW()
WHERE id = $3
"""

LISTING_COMPLETE = """
UPDATE listing_tasks
SET status = COALESCE($2, 'completed'),
    result = $2,
    worker_id = NULL,
    updated_at = NOW()
WHERE id = $1
"""

LISTING_RETURN = """
UPDATE listing_tasks
SET status = CASE
        WHEN retry_count + 1 >= 6 THEN 'failed'
        ELSE 'pending'
    END,
    worker_id = NULL,
    retry_count = retry_count + 1,
    updated_at = NOW()
WHERE id = $1
"""

LISTING_CLEANUP_STALE = """
UPDATE listing_tasks
SET status = 'pending',
    worker_id = NULL
WHERE status = 'in_progress'
  AND updated_at < NOW() - INTERVAL '5 minutes'
"""

LISTING_MARK_TIMEOUT = """
UPDATE listing_tasks
SET status = 'timeout',
    result = 'timeout',
    worker_id = NULL,
    updated_at = NOW()
WHERE item_id = ANY($1::text[])
  AND status IN ('pending', 'in_progress')
"""

LISTING_PENDING_COUNT = """
SELECT COUNT(*)
FROM listing_tasks
WHERE status = 'pending' AND retry_count < 6
"""

# === LOGGING ===
ACTION_LOG_INSERT = """
INSERT INTO action_logs (level, message, worker_id, server_id, extra, created_at)
VALUES ($1, $2, $3, $4, $5, $6)
"""

# === PHOTOS ===
PHOTO_INSERT_BATCH = """
INSERT INTO ebay_photos (item_id, photo_number, original_url, file_size, photo_data, created_at)
SELECT item_id, photo_number, original_url, file_size, photo_data, NOW()
FROM UNNEST(
    $1::text[],
    $2::int[],
    $3::text[],
    $4::int[],
    $5::bytea[]
) AS t(item_id, photo_number, original_url, file_size, photo_data)
"""

PHOTO_EXISTS_BY_ITEM = """
SELECT 1
FROM ebay_photos
WHERE item_id = $1
LIMIT 1
"""

PHOTO_EXISTS_BATCH = """
SELECT DISTINCT item_id
FROM ebay_photos
WHERE item_id = ANY($1::text[])
"""

TASK_STATUS_BATCH = """
SELECT DISTINCT ON (item_id)
    item_id,
    status,
    result,
    updated_at
FROM listing_tasks
WHERE item_id = ANY($1::text[])
ORDER BY item_id, created_at DESC
"""

TASK_RESULTS_SUMMARY = """
WITH latest AS (
    SELECT DISTINCT ON (item_id)
        item_id,
        status,
        result
    FROM listing_tasks
    WHERE item_id = ANY($1::text[])
    ORDER BY item_id, created_at DESC
)
SELECT
    COALESCE(result, status) AS final_result,
    COUNT(*) AS count
FROM latest
WHERE status NOT IN ('pending', 'in_progress')
GROUP BY COALESCE(result, status)
"""

WORKER_START_COUNT = """
SELECT server_id, COUNT(DISTINCT worker_id) AS workers
FROM action_logs
WHERE server_id = ANY($1::text[])
  AND created_at >= $2
  AND message ILIKE '%Воркер запущен%'
GROUP BY server_id
"""

WORKER_RUNNING_COUNT = """
WITH states AS (
    SELECT
        server_id,
        worker_id,
        MAX(CASE WHEN message ILIKE '%Воркер запущен%' THEN created_at END) AS started_at,
        MAX(CASE WHEN message ILIKE '%Воркер остановлен%' THEN created_at END) AS stopped_at
    FROM action_logs
    WHERE server_id = ANY($1::text[])
      AND created_at >= $2
      AND (
        message ILIKE '%Воркер запущен%'
        OR message ILIKE '%Воркер остановлен%'
      )
    GROUP BY server_id, worker_id
)
SELECT server_id, COUNT(*) AS workers
FROM states
WHERE started_at IS NOT NULL
  AND (stopped_at IS NULL OR started_at > stopped_at)
GROUP BY server_id
"""

# === LISTING TASKS (CREATE) ===
LISTING_INSERT = """
WITH incoming AS (
    SELECT DISTINCT UNNEST($1::text[]) AS item_id
),
filtered AS (
    SELECT i.item_id
    FROM incoming i
    LEFT JOIN listing_tasks lt
        ON lt.item_id = i.item_id
       AND lt.status IN ('pending', 'in_progress')
    LEFT JOIN ebay_photos ep
        ON ep.item_id = i.item_id
    WHERE lt.item_id IS NULL
      AND ep.item_id IS NULL
)
INSERT INTO listing_tasks (item_id, status, retry_count, created_at, updated_at)
SELECT item_id, 'pending', 0, NOW(), NOW()
FROM filtered
ON CONFLICT DO NOTHING
RETURNING item_id
"""
