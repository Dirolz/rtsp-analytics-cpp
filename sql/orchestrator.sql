CREATE TABLE stream (
    id uuid PRIMARY KEY,
    name varchar NOT NULL,
    url varchar NOT NULL,
    status varchar NOT NULL CHECK (status IN ('init_startup','in_startup_processing','active','init_shutdown','in_shutdown_processing','inactive')),
    heartbeat_frame_reader timestamptz,
    heartbeat_frame_preprocessor timestamptz,
    heartbeat_prediction_reader timestamptz,
    can_restart boolean NOT NULL DEFAULT true,
    last_startup_at timestamptz NOT NULL,
    last_event_at timestamptz NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE status_history (
    id bigserial PRIMARY KEY,
    stream_id uuid NOT NULL REFERENCES stream(id),
    status varchar NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX status_history_stream ON status_history(stream_id,created_at);
CREATE TABLE event_inbox (event_id uuid PRIMARY KEY, created_at timestamptz NOT NULL DEFAULT now());
CREATE TABLE event_outbox (
    id bigserial PRIMARY KEY,
    event_id uuid NOT NULL UNIQUE,
    type varchar NOT NULL CHECK (type IN ('init_startup','init_shutdown')),
    rtsp_url varchar,
    name varchar,
    stream_id uuid NOT NULL REFERENCES stream(id),
    is_sent boolean NOT NULL DEFAULT false,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    updated_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX event_outbox_pending ON event_outbox(id) WHERE NOT is_sent;
CREATE UNIQUE INDEX event_outbox_one_pending ON event_outbox(stream_id,type) WHERE NOT is_sent;
