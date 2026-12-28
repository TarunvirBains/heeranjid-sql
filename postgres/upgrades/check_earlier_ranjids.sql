-- Stops an installation that would replace RanjId generators from before 0.6.0,
-- unless heeranjid.earlier_ranjids_checked is set to true.
--
-- Those generators could issue RanjIds with a wrong timestamp, and the corrected
-- ones can issue the same IDs a second time. The guide has the steps:
-- https://github.com/TarunvirBains/HeeRanjID/blob/main/docs/migrations/misdated-ranjids.md
DO $$
BEGIN
    IF current_setting('heeranjid.earlier_ranjids_checked', true) IS DISTINCT FROM 'true'
       AND EXISTS (
           SELECT 1 FROM pg_proc AS p
           WHERE p.pronamespace = to_regnamespace(quote_ident(current_schema()))
             AND (p.proname = 'heer_configure' OR (p.proname = 'generate_ranjids' AND p.pronargs = 3))
             AND strpos(p.prosrc, 'div(current_tick, 2::NUMERIC ^ 41)') = 0
       )
    THEN
        RAISE EXCEPTION 'this database has RanjId generators from before 0.6.0, which could issue IDs with a wrong timestamp'
            USING DETAIL = 'The corrected generators can issue the same IDs a second time.',
                  HINT = 'Read https://github.com/TarunvirBains/HeeRanjID/blob/main/docs/migrations/misdated-ranjids.md and then run: SET heeranjid.earlier_ranjids_checked = ''true'';';
    END IF;
END;
$$;
