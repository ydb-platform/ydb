CREATE TABLE `/Root/tasks` (
    `hashed_key` Uint32,
    `queue_name` String,
    `task_id` String,
    `worker_id` Int32,
    `running` Bool,
    `eta` Timestamp,
    `lock_timeout` Timestamp,
    `num_fails` Int32,
    `num_reschedules` Int32,
    `body` String,
    `first_fail` Timestamp,
    `idempotency_run_id` String,
    PRIMARY KEY (`hashed_key`, `queue_name`, `task_id`)
);

CREATE TABLE `/Root/tasks_eta_002` (
    `eta` Timestamp,
    `hashed_key` Uint32,
    `queue_name` String,
    `task_id` String,
    PRIMARY KEY (`eta`, `hashed_key`, `queue_name`, `task_id`)
);

CREATE TABLE `/Root/tasks_processing_002` (
    `expiration_ts` Timestamp,
    `hashed_key` Uint32,
    `queue_name` String,
    `task_id` String,
    PRIMARY KEY (`expiration_ts`, `hashed_key`, `queue_name`, `task_id`)
);
