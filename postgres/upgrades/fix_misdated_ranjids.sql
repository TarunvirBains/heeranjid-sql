-- Corrects RanjIds that the PostgreSQL generators issued with a wrong timestamp
-- before version 0.6.0.
--
-- Why: the old generators split the timestamp with floor(tick / 2^41), and
-- PostgreSQL rounds that quotient before floor() sees it. Shortly before a
-- multiple of 2^41 or 2^29 ticks, the ID got a timestamp that is too late by
-- 2^41 ticks (25.45 days in microseconds) or 2^29 ticks, or, rarely, one that is
-- almost 2^41 ticks too early. A corrected generator reaches the late timestamps
-- in the future, and would then issue the same IDs a second time.
--
-- Who needs it: see docs/migrations/misdated-ranjids.md in the HeeRanjID
-- repository. Microsecond precision without a ranj_epoch_offset is not affected.
--
-- How: stop the writers, then run everything in one transaction, as the owner of
-- the tables and with HeeRanjID's schema in search_path:
--
--   BEGIN;
--   \i fix_misdated_ranjids.sql
--   -- every uuid column that holds IDs of the PostgreSQL generator
--   INSERT INTO ranjid_columns (table_name, column_name) VALUES
--       ('events', 'id'), ('comments', 'event_id');
--   -- columns with descending IDs (RanjIdDesc)
--   INSERT INTO ranjid_columns VALUES ('audit_log', 'id_desc', true);
--   SELECT * FROM pg_temp.fix_misdated_ranjids();
--   -- install the generators of 0.6.0 here, then
--   COMMIT;        -- or ROLLBACK, if this was only a look at the result
--
-- The function returns the old and the new value of every ID it changed. Keep
-- that list if other systems have copies of the IDs.
--
-- Good to know:
-- - The file only creates temporary objects, which disappear with the session.
-- - It reads every row of the listed columns. Triggers on the tables fire.
-- - Do not list columns with IDs that an application made itself, for example
--   with RanjId::new: their timestamps were never split by PostgreSQL.
-- - If the corrected generators are already installed, only IDs that are still
--   ahead of the last position of their node can be told apart. The others are
--   left alone, with a warning. This needs an unchanged epoch and precision.

CREATE TEMP TABLE IF NOT EXISTS ranjid_columns (
    table_name  REGCLASS NOT NULL,
    column_name NAME NOT NULL,
    descending  BOOLEAN NOT NULL DEFAULT false,
    PRIMARY KEY (table_name, column_name)
);

CREATE TEMP TABLE IF NOT EXISTS misdated_ranjids (
    wrong_id UUID PRIMARY KEY,
    right_id UUID NOT NULL,
    pass     INTEGER
);

-- The tick that the old generators put into an ID when they meant `tick`.
CREATE OR REPLACE FUNCTION pg_temp.old_ranjid_tick(tick NUMERIC)
RETURNS NUMERIC LANGUAGE sql IMMUTABLE AS $$
    SELECT (floor(tick / (2::NUMERIC ^ 41)) % (2::NUMERIC ^ 48)) * 2199023255552
         + (floor(tick / (2::NUMERIC ^ 29)) % (2::NUMERIC ^ 12)) * 536870912
         + tick % 536870912;
$$;

CREATE OR REPLACE FUNCTION pg_temp.ranjid_parts(
    id UUID, OUT is_ranjid BOOLEAN, OUT tick NUMERIC, OUT node_id INTEGER, OUT lo BIGINT
)
LANGUAGE plpgsql IMMUTABLE AS $$
DECLARE
    digits TEXT := replace(id::TEXT, '-', '');
    hi BIGINT := ('x' || left(digits, 16))::BIT(64)::BIGINT;
BEGIN
    lo := ('x' || right(digits, 16))::BIT(64)::BIGINT;
    is_ranjid := (hi >> 12) & 15 = 8 AND (lo >> 62) & 3 = 2;
    tick := ((hi >> 16) & 281474976710655)::NUMERIC * 2199023255552
          + (hi & 4095) * 536870912
          + ((lo >> 31) & 536870911);
    node_id := (lo >> 16) & 32767;
END;
$$;

-- The ID that should have been issued instead of `id`, or NULL if `id` is right.
CREATE OR REPLACE FUNCTION pg_temp.intended_ranjid(id UUID)
RETURNS UUID LANGUAGE plpgsql IMMUTABLE AS $$
DECLARE
    p RECORD;
    shift NUMERIC;
    intended NUMERIC;
    below_2_41 NUMERIC;
    below_2_29 NUMERIC;
BEGIN
    p := pg_temp.ranjid_parts(id);
    IF NOT p.is_ranjid THEN
        RETURN NULL;
    END IF;

    -- Cheap exit for nearly all IDs. The quotients kept at least 4 and 8
    -- decimals, so only the last 2^41 * 0.00005 and 2^29 * 0.000000005 ticks
    -- before a boundary were rounded up.
    below_2_41 := 2199023255552 - p.tick % 2199023255552;
    below_2_29 := 536870912 - p.tick % 536870912;
    IF below_2_41 > 109951163 AND below_2_29 > 3 THEN
        RETURN NULL;
    END IF;

    IF pg_temp.old_ranjid_tick(p.tick) = p.tick THEN
        RETURN NULL;
    END IF;
    FOREACH shift IN ARRAY ARRAY[2199023255552, 536870912, 536870912 - 2199023255552] LOOP
        intended := p.tick - shift;
        IF intended >= 0 AND pg_temp.old_ranjid_tick(intended) = p.tick THEN
            -- Every shift is a multiple of 2^29, so the lower half stays.
            RETURN (
                lpad(to_hex(
                    (div(intended, 2199023255552)::BIGINT << 16)
                    | (8 << 12)
                    | (div(intended, 536870912) % 4096)::BIGINT
                ), 16, '0')
                || lpad(to_hex(p.lo), 16, '0')
            )::UUID;
        END IF;
    END LOOP;
    RETURN NULL;
END;
$$;

CREATE OR REPLACE FUNCTION pg_temp.fix_misdated_ranjids()
RETURNS TABLE (old_id UUID, new_id UUID)
LANGUAGE plpgsql AS $$
DECLARE
    already_corrected BOOLEAN;
    skipped BIGINT;
    changed BIGINT;
    current_pass INTEGER := 0;
    col RECORD;
    fk RECORD;
    defer_commands TEXT[] := '{}';
    restore_commands TEXT[] := '{}';
    command TEXT;
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_temp.ranjid_columns) THEN
        RAISE EXCEPTION 'list the columns to check in ranjid_columns first';
    END IF;

    -- Waits for transactions that generated IDs, and keeps new ones out until
    -- this transaction ends.
    LOCK TABLE heer_ranj_node_state IN EXCLUSIVE MODE;

    SELECT p.prosrc LIKE '%div(current_tick, 2::NUMERIC ^ 41)%'
    INTO already_corrected
    FROM pg_proc AS p
    WHERE p.oid = 'generate_ranjids(integer, integer, boolean)'::REGPROCEDURE;

    -- An ID has to change everywhere at once, so both sides of a foreign key
    -- must be listed.
    FOR fk IN
        SELECT k.*,
               EXISTS (SELECT 1 FROM pg_temp.ranjid_columns AS l
                       WHERE l.table_name = k.child AND l.column_name = k.child_column) AS child_listed,
               EXISTS (SELECT 1 FROM pg_temp.ranjid_columns AS l
                       WHERE l.table_name = k.parent AND l.column_name = k.parent_column) AS parent_listed
        FROM (
            SELECT con.conrelid::REGCLASS AS child, ca.attname AS child_column,
                   con.confrelid::REGCLASS AS parent, pa.attname AS parent_column,
                   con.conname, con.confupdtype, con.condeferrable, con.condeferred
            FROM pg_constraint AS con
            CROSS JOIN LATERAL unnest(con.conkey, con.confkey) AS pair(child, parent)
            JOIN pg_attribute AS ca ON ca.attrelid = con.conrelid AND ca.attnum = pair.child
            JOIN pg_attribute AS pa ON pa.attrelid = con.confrelid AND pa.attnum = pair.parent
            WHERE con.contype = 'f' AND con.conparentid = 0
        ) AS k
    LOOP
        CONTINUE WHEN NOT fk.child_listed AND NOT fk.parent_listed;
        IF NOT fk.child_listed THEN
            RAISE EXCEPTION '%.% references %.% and must be listed in ranjid_columns too',
                fk.child, fk.child_column, fk.parent, fk.parent_column;
        ELSIF NOT fk.parent_listed THEN
            RAISE EXCEPTION '%.% is referenced by %.% and must be listed in ranjid_columns too',
                fk.parent, fk.parent_column, fk.child, fk.child_column;
        ELSIF fk.confupdtype NOT IN ('a', 'c') THEN
            RAISE EXCEPTION 'foreign key % on % has an ON UPDATE action that cannot follow a changed ID',
                fk.conname, fk.child
                USING HINT = 'Recreate it with ON UPDATE NO ACTION or CASCADE for the correction.';
        END IF;
        defer_commands := defer_commands || format(
            'ALTER TABLE %s ALTER CONSTRAINT %I DEFERRABLE INITIALLY DEFERRED', fk.child, fk.conname);
        restore_commands := restore_commands || format(
            'ALTER TABLE %s ALTER CONSTRAINT %I %s', fk.child, fk.conname,
            CASE WHEN fk.condeferred THEN 'DEFERRABLE INITIALLY DEFERRED'
                 WHEN fk.condeferrable THEN 'DEFERRABLE INITIALLY IMMEDIATE'
                 ELSE 'NOT DEFERRABLE' END);
    END LOOP;

    TRUNCATE pg_temp.misdated_ranjids;
    FOR col IN SELECT l.* FROM pg_temp.ranjid_columns AS l LOOP
        EXECUTE format(
            'INSERT INTO pg_temp.misdated_ranjids (wrong_id, right_id)
             SELECT found.id, found.intended
             FROM (SELECT v.id, pg_temp.intended_ranjid(v.id) AS intended
                   FROM (SELECT %2$s AS id FROM %1$s AS t WHERE t.%3$I IS NOT NULL) AS v
                   OFFSET 0) AS found
             WHERE found.intended IS NOT NULL
             ON CONFLICT DO NOTHING',
            col.table_name,
            format(CASE WHEN col.descending THEN 'ranjid_to_asc(t.%I)' ELSE 't.%I' END, col.column_name),
            col.column_name);
    END LOOP;

    IF already_corrected THEN
        -- A corrected generator never went past the last position of its node, so
        -- an ID ahead of that position is an old one. Behind it, a right ID looks
        -- the same as a wrong one.
        DELETE FROM pg_temp.misdated_ranjids AS m
        WHERE EXISTS (
            SELECT 1
            FROM pg_temp.ranjid_parts(m.wrong_id) AS p
            JOIN heer_ranj_node_state AS s ON s.node_id = p.node_id
            WHERE p.tick <= s.last_id_time
        );
        GET DIAGNOSTICS skipped = ROW_COUNT;
        IF skipped > 0 THEN
            RAISE WARNING '% IDs may be misdated but were left alone, because the corrected generators may have issued them', skipped;
        END IF;
    END IF;

    IF NOT EXISTS (SELECT 1 FROM pg_temp.misdated_ranjids) THEN
        RETURN;
    END IF;
    ANALYZE pg_temp.misdated_ranjids;

    FOREACH command IN ARRAY defer_commands LOOP
        EXECUTE command;
    END LOOP;

    -- The right ID of one row can be the wrong ID of another. Free it first.
    LOOP
        current_pass := current_pass + 1;
        UPDATE pg_temp.misdated_ranjids AS m
        SET pass = current_pass
        WHERE m.pass IS NULL
          AND NOT EXISTS (
              SELECT 1 FROM pg_temp.misdated_ranjids AS other
              WHERE other.wrong_id = m.right_id AND other.pass IS NULL
          );
        GET DIAGNOSTICS changed = ROW_COUNT;
        EXIT WHEN changed = 0;

        FOR col IN SELECT l.* FROM pg_temp.ranjid_columns AS l LOOP
            EXECUTE format(
                CASE WHEN col.descending THEN
                    'UPDATE %1$s AS t SET %2$I = ranjid_to_desc(m.right_id)
                     FROM pg_temp.misdated_ranjids AS m
                     WHERE t.%2$I = ranjid_to_desc(m.wrong_id) AND m.pass = $1'
                ELSE
                    'UPDATE %1$s AS t SET %2$I = m.right_id
                     FROM pg_temp.misdated_ranjids AS m
                     WHERE t.%2$I = m.wrong_id AND m.pass = $1'
                END, col.table_name, col.column_name)
            USING current_pass;
        END LOOP;
    END LOOP;

    -- Check the foreign keys now, then put them back as they were.
    SET CONSTRAINTS ALL IMMEDIATE;
    FOREACH command IN ARRAY restore_commands LOOP
        EXECUTE command;
    END LOOP;

    RETURN QUERY
    SELECT m.wrong_id, m.right_id FROM pg_temp.misdated_ranjids AS m ORDER BY m.wrong_id;
END;
$$;
