-- Track the host schema of each migration (multi-column PK).
ALTER TABLE public._pogo_migration
ADD COLUMN schema_name VARCHAR(64);  -- Host schema for this set of migrations.

UPDATE public._pogo_migration SET schema_name = 'public';

ALTER TABLE public._pogo_migration
ALTER COLUMN schema_name SET NOT NULL,
DROP CONSTRAINT _pogo_migration_pkey,
ADD PRIMARY KEY (migration_hash, schema_name);
