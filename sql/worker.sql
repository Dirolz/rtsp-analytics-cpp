CREATE TABLE stream (
    id uuid PRIMARY KEY,
    name varchar NOT NULL,
    url varchar NOT NULL,
    status varchar NOT NULL CHECK (status IN ('active','inactive')),
    generation bigint NOT NULL DEFAULT 1,
    last_event_at timestamptz NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE event_inbox (event_id uuid PRIMARY KEY, created_at timestamptz NOT NULL DEFAULT now());
CREATE INDEX active_streams ON stream(id) WHERE status='active';
