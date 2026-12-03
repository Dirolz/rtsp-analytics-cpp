CREATE TABLE frame (
    id uuid PRIMARY KEY,
    order_id bigint NOT NULL CHECK (order_id > 0),
    stream_id uuid NOT NULL,
    status varchar NOT NULL CHECK (status IN ('new','preprocessed','processed')),
    data bytea NOT NULL,
    hashsum varchar(64) NOT NULL,
    preprocessed_data bytea,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    UNIQUE (stream_id, order_id),
    UNIQUE (stream_id, hashsum)
);
CREATE INDEX frame_new ON frame(stream_id,order_id) WHERE status='new';
CREATE TABLE frame_outbox (
    id bigserial PRIMARY KEY,
    frame_id uuid NOT NULL UNIQUE REFERENCES frame(id),
    is_sent_inference boolean NOT NULL DEFAULT false,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX frame_outbox_pending ON frame_outbox(id) WHERE NOT is_sent_inference;
CREATE TABLE prediction (
    id bigserial PRIMARY KEY,
    frame_id uuid NOT NULL UNIQUE REFERENCES frame(id),
    stream_id uuid NOT NULL,
    is_human_in_frame boolean NOT NULL,
    created_at timestamptz NOT NULL,
    updated_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX prediction_human ON prediction(stream_id,created_at) WHERE is_human_in_frame;
CREATE TABLE heartbeat_outbox (
    id bigserial PRIMARY KEY,
    source varchar NOT NULL CHECK (source IN ('frame_reader','frame_preprocessor','prediction_reader')),
    stream_id uuid NOT NULL,
    is_sent boolean NOT NULL DEFAULT false,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    updated_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX heartbeat_outbox_pending ON heartbeat_outbox(id) WHERE NOT is_sent;
-- Durable hand-off handles predictions arriving before this service consumes startup.
CREATE TABLE prediction_inbox (
    frame_id uuid PRIMARY KEY REFERENCES frame(id),
    payload jsonb NOT NULL,
    received_at timestamptz NOT NULL DEFAULT now()
);
