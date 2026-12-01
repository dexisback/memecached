CREATE TABLE users (
    id    TEXT PRIMARY KEY,
    value TEXT NOT NULL
);

-- Function that fires the notification
CREATE OR REPLACE FUNCTION notify_cache_invalidation()
RETURNS trigger AS $$
BEGIN
    IF TG_OP = 'DELETE' THEN
        PERFORM pg_notify('cache_invalidate', OLD.id::text);
    ELSE
        PERFORM pg_notify('cache_invalidate', NEW.id::text);
    END IF;
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

-- Trigger on insert/update/delete
CREATE TRIGGER cache_invalidate_trigger
AFTER INSERT OR UPDATE OR DELETE ON users
FOR EACH ROW EXECUTE FUNCTION notify_cache_invalidation();

-- Seed data
INSERT INTO users (id, value) VALUES
    ('user:1', 'alice'),
    ('user:2', 'bob'),
    ('user:3', 'charlie');
