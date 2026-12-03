CREATE TABLE request (
    request_id varchar(256) NOT NULL,
    path varchar NOT NULL,
    is_processed boolean NOT NULL DEFAULT false,
    is_success boolean,
    code integer,
    error varchar,
    response jsonb,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (path, request_id)
);
CREATE TABLE event_outbox (
    id bigserial PRIMARY KEY,
    event_id uuid NOT NULL UNIQUE,
    type varchar NOT NULL CHECK (type IN ('init_startup','init_shutdown')),
    rtsp_url varchar,
    name varchar,
    stream_id uuid NOT NULL,
    is_sent boolean NOT NULL DEFAULT false,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    updated_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX event_outbox_pending ON event_outbox(id) WHERE NOT is_sent;
