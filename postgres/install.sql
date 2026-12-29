\set ON_ERROR_STOP on
\i postgres/upgrades/check_earlier_ranjids.sql
\i postgres/schema.sql
\i postgres/functions/session.sql
\i postgres/functions/generate_heerid.sql
\i postgres/functions/generate_ranjid.sql
\i postgres/functions/configure.sql
