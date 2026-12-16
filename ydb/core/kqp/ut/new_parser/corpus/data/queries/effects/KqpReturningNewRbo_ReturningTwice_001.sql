--!syntax_v1
DECLARE $eta AS Timestamp;
DECLARE $expiration_ts AS Timestamp;
DECLARE $limit AS Int32;

$to_move = (
    SELECT $expiration_ts AS expiration_ts, eta, hashed_key, queue_name, task_id
    FROM tasks_eta_002
    WHERE eta <= $eta
    ORDER BY eta, hashed_key, queue_name, task_id
    LIMIT $limit
);

UPSERT INTO tasks_processing_002 (expiration_ts, hashed_key, queue_name, task_id)
SELECT expiration_ts, hashed_key, queue_name, task_id FROM $to_move
RETURNING expiration_ts, hashed_key, queue_name, task_id;

UPSERT INTO tasks (hashed_key, queue_name, task_id, running, lock_timeout)
SELECT hashed_key, queue_name, task_id, True as running, $expiration_ts AS lock_timeout FROM $to_move;

DELETE FROM tasks_eta_002 ON
SELECT eta, hashed_key, queue_name, task_id FROM $to_move;
