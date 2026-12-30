-- Add indexes for sequence lookup/inspection, dead-letter filtering, and active workflow listing.

CREATE INDEX IF NOT EXISTS river_job_sequence_key_id_idx
    ON /* TEMPLATE: schema */river_job ((metadata->>'riverpro_sequence_key'), id)
    WHERE metadata ? 'riverpro_sequence_key';

CREATE INDEX IF NOT EXISTS river_job_dead_letter_kind_id_idx
    ON /* TEMPLATE: schema */river_job_dead_letter (kind, id DESC);

CREATE INDEX IF NOT EXISTS river_job_dead_letter_queue_id_idx
    ON /* TEMPLATE: schema */river_job_dead_letter (queue, id DESC);

CREATE INDEX IF NOT EXISTS river_job_dead_letter_tags_idx
    ON /* TEMPLATE: schema */river_job_dead_letter USING gin (tags);

CREATE INDEX IF NOT EXISTS river_workflow_active_id_idx
    ON /* TEMPLATE: schema */river_workflow (id)
    WHERE state IN ('active', 'retryable');
