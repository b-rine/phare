CREATE TABLE IF NOT EXISTS runs (
    id                         serial PRIMARY KEY,
    started_at                 timestamptz NOT NULL DEFAULT now(),
    ended_at                   timestamptz,
    platform                   text NOT NULL,
    source_type                text NOT NULL,
    config_json                jsonb,
    git_commit                 text,
    ground_truth_end_pose_json jsonb
);

-- The idempotency ledger. The composite primary key IS the idempotency
-- mechanism: a batch is claimed by inserting here, and PostgreSQL's unique
-- index is what serialises two concurrent claims of the same batch.
CREATE TABLE IF NOT EXISTS ingest_batches (
    batch_id    uuid NOT NULL,
    run_id      integer NOT NULL REFERENCES runs (id),
    stream      text NOT NULL,
    received_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (run_id, stream, batch_id)
);

CREATE TABLE IF NOT EXISTS poses (
    id          bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    run_id      integer NOT NULL REFERENCES runs (id),
    t           double precision NOT NULL,
    received_at timestamptz NOT NULL DEFAULT now(),
    batch_id    uuid NOT NULL,
    seq         integer NOT NULL,
    x           double precision NOT NULL,
    y           double precision NOT NULL,
    z           double precision NOT NULL,
    qw          double precision NOT NULL,
    qx          double precision NOT NULL,
    qy          double precision NOT NULL,
    qz          double precision NOT NULL,
    cov_json    jsonb
);
CREATE INDEX IF NOT EXISTS ix_poses_run_id_t ON poses (run_id, t);

CREATE TABLE IF NOT EXISTS imu_samples (
    id          bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    run_id      integer NOT NULL REFERENCES runs (id),
    t           double precision NOT NULL,
    received_at timestamptz NOT NULL DEFAULT now(),
    batch_id    uuid NOT NULL,
    seq         integer NOT NULL,
    ax          double precision NOT NULL,
    ay          double precision NOT NULL,
    az          double precision NOT NULL,
    gx          double precision NOT NULL,
    gy          double precision NOT NULL,
    gz          double precision NOT NULL
);
CREATE INDEX IF NOT EXISTS ix_imu_samples_run_id_t ON imu_samples (run_id, t);

CREATE TABLE IF NOT EXISTS frame_meta (
    id          bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    run_id      integer NOT NULL REFERENCES runs (id),
    t           double precision NOT NULL,
    received_at timestamptz NOT NULL DEFAULT now(),
    batch_id    uuid NOT NULL,
    seq         integer NOT NULL,
    frame_path  text,
    blob_ref    text NOT NULL,
    width       integer NOT NULL,
    height      integer NOT NULL,
    exposure_ms double precision
);
CREATE INDEX IF NOT EXISTS ix_frame_meta_run_id_t ON frame_meta (run_id, t);

CREATE TABLE IF NOT EXISTS ttc_estimates (
    id          bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    run_id      integer NOT NULL REFERENCES runs (id),
    t           double precision NOT NULL,
    received_at timestamptz NOT NULL DEFAULT now(),
    batch_id    uuid NOT NULL,
    seq         integer NOT NULL,
    object_id   text NOT NULL,
    ttc_seconds double precision NOT NULL,
    bbox_json   jsonb
);
CREATE INDEX IF NOT EXISTS ix_ttc_estimates_run_id_t ON ttc_estimates (run_id, t);

CREATE TABLE IF NOT EXISTS fpga_metrics (
    id              bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    run_id          integer NOT NULL REFERENCES runs (id),
    t               double precision NOT NULL,
    received_at     timestamptz NOT NULL DEFAULT now(),
    batch_id        uuid NOT NULL,
    seq             integer NOT NULL,
    stage           text NOT NULL,
    latency_us      double precision NOT NULL,
    throughput_mbps double precision NOT NULL
);
CREATE INDEX IF NOT EXISTS ix_fpga_metrics_run_id_t ON fpga_metrics (run_id, t);
