-- mini-livegraph schema
-- Tables tracked by the logical replication publication.

CREATE TABLE IF NOT EXISTS files (
    id         BIGSERIAL PRIMARY KEY,
    name       TEXT,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS comments (
    id         BIGSERIAL PRIMARY KEY,
    file_id    BIGINT NOT NULL REFERENCES files(id) ON DELETE CASCADE,
    author     TEXT,
    body       TEXT,
    resolved   BOOLEAN NOT NULL DEFAULT false,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- REPLICA IDENTITY FULL makes the old tuple (OLD) in UPDATE/DELETE WAL records
-- contain every column, not just the primary key. Required so the tailer can
-- still know which comment's file_id was affected after a DELETE or UPDATE.
ALTER TABLE files REPLICA IDENTITY FULL;
ALTER TABLE comments REPLICA IDENTITY FULL;

-- Publication consumed by the tailer via the pgoutput plugin.
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_publication WHERE pubname = 'livegraph_pub') THEN
        CREATE PUBLICATION livegraph_pub FOR TABLE files, comments;
    END IF;
END
$$;

-- Seed data (idempotent on re-run).
INSERT INTO files (id, name) VALUES
    (1, 'design-doc.md'),
    (2, 'roadmap-q1.md'),
    (3, 'incident-postmortem.md'),
    (4, 'onboarding-notes.md')
ON CONFLICT (id) DO NOTHING;

INSERT INTO comments (id, file_id, author, body, resolved) VALUES
    (1, 1, 'alice', 'Add a diagram for the WAL tailer.', false),
    (2, 1, 'bob',   'Should we mention replication slots?', false),
    (3, 1, 'carol', 'Looks good to me.', true),
    (4, 2, 'alice', 'Q1 milestones need dates.', false),
    (5, 2, 'dave',  'I can own the tailer milestone.', false),
    (6, 3, 'bob',   'Root cause section is thin.', false),
    (7, 3, 'carol', 'Add timeline of the outage.', true),
    (8, 4, 'dave',  'Link the local dev setup docs.', false)
ON CONFLICT (id) DO NOTHING;

SELECT setval(pg_get_serial_sequence('files', 'id'), COALESCE((SELECT max(id) FROM files), 1), true);
SELECT setval(pg_get_serial_sequence('comments', 'id'), COALESCE((SELECT max(id) FROM comments), 1), true);
