CREATE TABLE support_follow_up (
    ticket_id text NOT NULL,
    message_id text NOT NULL,
    customer_id text NOT NULL,
    action_kind text NOT NULL CHECK (action_kind = 'callback'),
    source_sha256 text NOT NULL CHECK (source_sha256 ~ '^[0-9a-f]{64}$'),
    PRIMARY KEY (ticket_id, message_id)
);
