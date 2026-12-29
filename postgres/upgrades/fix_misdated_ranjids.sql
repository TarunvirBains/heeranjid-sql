-- Corrects RanjIds that the PostgreSQL generators issued with a wrong timestamp
-- before version 0.6.0. Read docs/migrations/misdated-ranjids.md in the
-- HeeRanjID repository first: most databases do not need this.
--
-- Stop the writers. Run this in one transaction, before you install 0.6.0, as
-- the owner of the tables and with the schema of HeeRanjID in search_path:
--
--   \set ON_ERROR_STOP on
--   BEGIN;
--   \i postgres/upgrades/fix_misdated_ranjids.sql
--   -- every uuid column with RanjIds of this database
--   INSERT INTO ranjid_columns (table_name, column_name) VALUES
--       ('events', 'id'), ('comments', 'event_id');
--   -- columns with descending IDs (RanjIdDesc)
--   INSERT INTO ranjid_columns VALUES ('audit_log', 'id_desc', true);
--   SELECT * FROM pg_temp.fix_misdated_ranjids(only_old_generators => true);
--   -- install the generators of 0.6.0 here, then
--   COMMIT;        -- or ROLLBACK, if you only want to see the list
--
-- only_old_generators is your statement that PostgreSQL generators from before
-- 0.6.0 issued every ID in these columns. The script cannot find that out: a
-- right ID of another source can look like a wrong one.
--
-- The script changes an ID only if exactly one original is possible. It stops
-- with an error, and changes nothing, if anything is in doubt: an ID with several
-- originals or none, an original that is already in use, a foreign key that it
-- cannot follow, or a table that is partitioned, inherited, or has triggers,
-- rules or row security. The guide has a way to upgrade without changing IDs.
--
-- Everything it creates is temporary and disappears with the session.

CREATE TEMP TABLE IF NOT EXISTS ranjid_columns (
    table_name  REGCLASS NOT NULL,
    column_name NAME NOT NULL,
    descending  BOOLEAN NOT NULL DEFAULT false,
    PRIMARY KEY (table_name, column_name)
);

-- The suspicious IDs, as they are in the column. The originals are ascending.
CREATE TEMP TABLE IF NOT EXISTS misdated_ranjids (
    table_name  REGCLASS NOT NULL,
    column_name NAME NOT NULL,
    old_id      UUID NOT NULL,
    originals   UUID[] NOT NULL,
    new_id      UUID,
    row_count   BIGINT NOT NULL,
    PRIMARY KEY (table_name, column_name, old_id)
);

-- Converts between RanjId and RanjIdDesc, in both directions.
CREATE OR REPLACE FUNCTION pg_temp.flip_ranjid(id UUID)
RETURNS UUID LANGUAGE sql IMMUTABLE AS $$
    SELECT string_agg(lpad(to_hex(
               ('x' || substr(replace(id::TEXT, '-', ''), part.start, 16))::BIT(64)::BIGINT
               # part.mask), 16, '0'), '' ORDER BY part.start)::UUID
    FROM (VALUES (1, x'FFFFFFFFFFFF0FFF'::BIGINT), (17, x'0FFFFFFF8000FFFF'::BIGINT))
         AS part(start, mask);
$$;

-- The tick that the old generators stored when they meant `tick`.
CREATE OR REPLACE FUNCTION pg_temp.old_ranjid_tick(tick NUMERIC)
RETURNS NUMERIC LANGUAGE sql IMMUTABLE AS $$
    SELECT (floor(tick / (2::NUMERIC ^ 41)) % (2::NUMERIC ^ 48)) * 2199023255552
         + (floor(tick / (2::NUMERIC ^ 29)) % (2::NUMERIC ^ 12)) * 536870912
         + tick % 536870912;
$$;

-- All IDs that the old generators may have meant when they issued `id`. NULL is a
-- shortcut for "only `id` itself".
CREATE OR REPLACE FUNCTION pg_temp.ranjid_originals(id UUID)
RETURNS UUID[] LANGUAGE plpgsql IMMUTABLE AS $$
DECLARE
    digits TEXT := replace(id::TEXT, '-', '');
    hi BIGINT := ('x' || left(digits, 16))::BIT(64)::BIGINT;
    lo BIGINT := ('x' || right(digits, 16))::BIT(64)::BIGINT;
    ticks_2_89 CONSTANT NUMERIC := 618970019642690137449562112;
    below_2_29 BIGINT := 536870912 - ((lo >> 31) & 536870911);
    stored NUMERIC;
    shift NUMERIC;
    tick NUMERIC;
    originals UUID[] := '{}';
BEGIN
    IF (hi >> 12) & 15 <> 8 OR (lo >> 62) & 3 <> 2 THEN
        RAISE EXCEPTION '% is not a RanjId', id;
    END IF;

    -- The quotients had at least 4 and 8 decimals. So only the last
    -- 2^41 * 0.00005 and 2^29 * 0.000000005 ticks before a multiple were rounded.
    IF below_2_29 > 2 AND (hi & 4095 <> 4095 OR below_2_29 > 109951163) THEN
        RETURN NULL;
    END IF;

    -- Rounding added 1 to the upper part, to the middle part, or to both. The
    -- middle part goes from 4095 to 0, and the upper part from 2^48 - 1 to 0.
    stored := ((hi >> 16) & 281474976710655)::NUMERIC * 2199023255552
            + (hi & 4095) * 536870912 + (536870912 - below_2_29);
    FOREACH shift IN ARRAY ARRAY[0, 2199023255552, 536870912, 536870912 - 2199023255552] LOOP
        tick := (stored - shift + ticks_2_89) % ticks_2_89;
        IF pg_temp.old_ranjid_tick(tick) = stored THEN
            -- Every shift is a multiple of 2^29, so the lower half stays.
            originals := originals || (
                lpad(to_hex((div(tick, 2199023255552)::BIGINT << 16) | (8 << 12)
                            | (div(tick, 536870912) % 4096)::BIGINT), 16, '0')
                || right(digits, 16))::UUID;
        END IF;
    END LOOP;
    RETURN originals;
END;
$$;

CREATE OR REPLACE FUNCTION pg_temp.fix_misdated_ranjids(only_old_generators BOOLEAN DEFAULT false)
RETURNS TABLE (table_name REGCLASS, column_name NAME, old_id UUID, new_id UUID, row_count BIGINT)
LANGUAGE plpgsql AS $$
#variable_conflict use_column
DECLARE
    col RECORD;
    fk RECORD;
    problem TEXT;
    found BOOLEAN;
    defer_commands TEXT[] := '{}';
    restore_commands TEXT[] := '{}';
    command TEXT;
BEGIN
    IF only_old_generators IS NOT TRUE THEN
        RAISE EXCEPTION 'pass only_old_generators => true if generators from before 0.6.0 issued every ID in the listed columns'
            USING HINT = 'A right ID of another source can look like a wrong one.';
    ELSIF NOT EXISTS (SELECT 1 FROM pg_temp.ranjid_columns) THEN
        RAISE EXCEPTION 'list the columns to check in ranjid_columns first';
    END IF;

    -- Waits for transactions that generated IDs, and keeps new ones out.
    LOCK TABLE heer_ranj_node_state IN EXCLUSIVE MODE;

    IF NOT EXISTS (
        SELECT 1 FROM pg_proc AS p
        WHERE p.oid = to_regprocedure('generate_ranjids(integer, integer, boolean)')
          AND strpos(p.prosrc, 'floor(current_tick / (2::NUMERIC ^ 41))') > 0
          AND strpos(p.prosrc, 'floor(current_tick / (2::NUMERIC ^ 29))') > 0
    ) THEN
        RAISE EXCEPTION 'the installed generate_ranjids() is not one from before 0.6.0'
            USING HINT = 'Once other generators have run, right and wrong IDs cannot be told apart.';
    END IF;

    TRUNCATE pg_temp.misdated_ranjids;
    FOR col IN SELECT * FROM pg_temp.ranjid_columns ORDER BY table_name, column_name LOOP
        EXECUTE format('LOCK TABLE %s IN SHARE ROW EXCLUSIVE MODE', col.table_name);

        SELECT CASE
            WHEN c.relkind <> 'r' OR c.relispartition OR EXISTS (
                SELECT 1 FROM pg_inherits AS i WHERE c.oid IN (i.inhrelid, i.inhparent)
            ) THEN 'is not a plain table without partitions or inheritance'
            WHEN EXISTS (
                SELECT 1 FROM pg_trigger AS t
                WHERE t.tgrelid = c.oid AND NOT t.tgisinternal AND t.tgenabled <> 'D'
            ) THEN 'has triggers, which could change the result'
            WHEN EXISTS (SELECT 1 FROM pg_rewrite AS r WHERE r.ev_class = c.oid)
                THEN 'has rules, which could change the result'
            WHEN row_security_active(c.oid) THEN 'has row security, which can hide rows'
            WHEN NOT EXISTS (
                SELECT 1 FROM pg_attribute AS a
                WHERE a.attrelid = c.oid AND a.attname = col.column_name
                  AND a.atttypid = 'uuid'::REGTYPE AND a.attgenerated = ''
            ) THEN format('has no ordinary uuid column %I', col.column_name)
        END
        INTO problem
        FROM pg_class AS c
        WHERE c.oid = col.table_name;
        IF problem IS NOT NULL THEN
            RAISE EXCEPTION '% %', col.table_name, problem;
        END IF;

        EXECUTE format(
            'INSERT INTO pg_temp.misdated_ranjids (table_name, column_name, old_id, originals, row_count)
             SELECT $1, $2, s.id, s.originals, count(*)
             FROM (SELECT t.%2$I AS id, pg_temp.ranjid_originals(%3$s) AS originals
                   FROM %1$s AS t WHERE t.%2$I IS NOT NULL OFFSET 0) AS s
             WHERE s.originals IS NOT NULL
             GROUP BY s.id, s.originals',
            col.table_name, col.column_name,
            format(CASE WHEN col.descending THEN 'pg_temp.flip_ranjid(t.%I)' ELSE 't.%I' END, col.column_name))
        USING col.table_name, col.column_name;

        UPDATE pg_temp.misdated_ranjids AS m
        SET new_id = CASE WHEN col.descending THEN pg_temp.flip_ranjid(m.originals[1]) ELSE m.originals[1] END
        WHERE m.table_name = col.table_name AND m.column_name = col.column_name
          AND cardinality(m.originals) = 1;
    END LOOP;
    DELETE FROM pg_temp.misdated_ranjids AS m WHERE m.new_id = m.old_id;

    SELECT string_agg(format('%s in %s.%I has %s', d.old_id, d.table_name, d.column_name,
               CASE cardinality(d.originals) WHEN 0 THEN 'none' ELSE cardinality(d.originals)::TEXT END), E'\n')
    INTO problem
    FROM (SELECT * FROM pg_temp.misdated_ranjids AS m WHERE m.new_id IS NULL LIMIT 20) AS d;
    IF problem IS NOT NULL THEN
        RAISE EXCEPTION 'some IDs do not have exactly one possible original'
            USING DETAIL = problem,
                  HINT = 'An ID without one was not issued by a generator from before 0.6.0.';
    END IF;

    IF NOT EXISTS (SELECT 1 FROM pg_temp.misdated_ranjids) THEN
        RETURN;
    END IF;

    -- The same ID has to change on both sides of a foreign key.
    FOR fk IN
        SELECT con.conrelid::REGCLASS AS child, ca.attname AS child_column, con.conname,
               con.condeferrable, con.condeferred, con.confupdtype,
               con.confrelid::REGCLASS AS parent, pa.attname AS parent_column,
               cl.descending AS child_descending, pl.descending AS parent_descending,
               COALESCE((to_jsonb(con) ->> 'conenforced')::BOOLEAN, true) AS enforced
        FROM pg_constraint AS con
        CROSS JOIN LATERAL unnest(con.conkey, con.confkey) AS pair(child, parent)
        JOIN pg_attribute AS ca ON ca.attrelid = con.conrelid AND ca.attnum = pair.child
        JOIN pg_attribute AS pa ON pa.attrelid = con.confrelid AND pa.attnum = pair.parent
        LEFT JOIN pg_temp.ranjid_columns AS cl
            ON cl.table_name = con.conrelid AND cl.column_name = ca.attname
        LEFT JOIN pg_temp.ranjid_columns AS pl
            ON pl.table_name = con.confrelid AND pl.column_name = pa.attname
        WHERE con.contype = 'f' AND (cl.table_name IS NOT NULL OR pl.table_name IS NOT NULL)
    LOOP
        IF fk.child_descending IS NULL OR fk.parent_descending IS NULL THEN
            RAISE EXCEPTION 'list both %.% and %.% in ranjid_columns: a foreign key connects them',
                fk.child, fk.child_column, fk.parent, fk.parent_column;
        ELSIF fk.child_descending <> fk.parent_descending
              OR fk.confupdtype NOT IN ('a', 'c') OR NOT fk.enforced THEN
            RAISE EXCEPTION 'foreign key % on % cannot follow a changed ID', fk.conname, fk.child
                USING HINT = 'It must be enforced, with ON UPDATE NO ACTION or CASCADE, and both sides ascending or both descending.';
        END IF;
        defer_commands := defer_commands || format(
            'ALTER TABLE %s ALTER CONSTRAINT %I DEFERRABLE INITIALLY DEFERRED', fk.child, fk.conname);
        restore_commands := restore_commands || format(
            'ALTER TABLE %s ALTER CONSTRAINT %I %s', fk.child, fk.conname,
            CASE WHEN fk.condeferred THEN 'DEFERRABLE INITIALLY DEFERRED'
                 WHEN fk.condeferrable THEN 'DEFERRABLE INITIALLY IMMEDIATE'
                 ELSE 'NOT DEFERRABLE' END);
    END LOOP;

    -- This also refuses chains and cycles, where one original is another wrong ID.
    FOR col IN SELECT * FROM pg_temp.ranjid_columns LOOP
        EXECUTE format(
            'SELECT EXISTS (
                 SELECT 1 FROM %1$s AS t WHERE t.%2$I IN (
                     SELECT unnest(ARRAY[m.originals[1], pg_temp.flip_ranjid(m.originals[1])])
                     FROM pg_temp.misdated_ranjids AS m))',
            col.table_name, col.column_name)
        INTO found;
        IF found THEN
            RAISE EXCEPTION '%.% already contains the original of a wrong ID', col.table_name, col.column_name;
        END IF;
    END LOOP;

    FOREACH command IN ARRAY defer_commands LOOP
        EXECUTE command;
    END LOOP;
    FOR col IN SELECT * FROM pg_temp.ranjid_columns LOOP
        EXECUTE format(
            'UPDATE %1$s AS t SET %2$I = m.new_id FROM pg_temp.misdated_ranjids AS m
             WHERE m.table_name = $1 AND m.column_name = $2 AND t.%2$I = m.old_id',
            col.table_name, col.column_name)
        USING col.table_name, col.column_name;
    END LOOP;
    SET CONSTRAINTS ALL IMMEDIATE;
    FOREACH command IN ARRAY restore_commands LOOP
        EXECUTE command;
    END LOOP;

    -- Look at the tables again: every row must have its new ID, and none the old.
    FOR col IN SELECT * FROM pg_temp.ranjid_columns LOOP
        EXECUTE format(
            'SELECT EXISTS (
                 SELECT 1 FROM %1$s AS t
                 WHERE t.%2$I IN (SELECT m.old_id FROM pg_temp.misdated_ranjids AS m
                                  WHERE m.table_name = $1 AND m.column_name = $2)
             ) OR EXISTS (
                 SELECT 1 FROM pg_temp.misdated_ranjids AS m
                 LEFT JOIN (SELECT t.%2$I AS id, count(*) AS n FROM %1$s AS t GROUP BY 1) AS now
                     ON now.id = m.new_id
                 WHERE m.table_name = $1 AND m.column_name = $2
                   AND now.n IS DISTINCT FROM m.row_count)',
            col.table_name, col.column_name)
        INTO found
        USING col.table_name, col.column_name;
        IF found THEN
            RAISE EXCEPTION 'the IDs in %.% are not as expected after the change', col.table_name, col.column_name;
        END IF;
    END LOOP;

    RETURN QUERY
    SELECT m.table_name, m.column_name, m.old_id, m.new_id, m.row_count
    FROM pg_temp.misdated_ranjids AS m
    ORDER BY m.table_name::TEXT, m.column_name, m.old_id;
END;
$$;
