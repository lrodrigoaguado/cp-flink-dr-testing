-- Per-site login roles for the shared CMF catalog (the DR FENCE identities).
-- Runs once, on a FRESH pg-data volume, as the 'cmf' superuser against the 'cmf'
-- database. deploy-general-services.sh re-asserts these idempotently from
-- versions.env, so this file is the first-boot bootstrap and versions.env stays
-- the single source of truth for the passwords.
--
-- 'cmf' is the database owner. Each site logs in as its own role but SET role TO
-- cmf, so every object CMF creates is uniformly owned by 'cmf' and BOTH sites can
-- read/write the one shared catalog. Fencing a site = ALTER ROLE <role> NOLOGIN
-- (done from the scripts), which the returning site cannot bypass.
CREATE ROLE cmf_primary   LOGIN PASSWORD 'cmf-primary-secret';
CREATE ROLE cmf_secondary LOGIN PASSWORD 'cmf-secondary-secret';
GRANT cmf TO cmf_primary, cmf_secondary;
ALTER ROLE cmf_primary   IN DATABASE cmf SET role TO cmf;
ALTER ROLE cmf_secondary IN DATABASE cmf SET role TO cmf;
