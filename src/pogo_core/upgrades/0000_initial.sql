-- Create pogo tables (single-column PK, no schema_name).
CREATE TABLE public._pogo_migration (
    migration_hash VARCHAR(64),  -- sha256 hash of the migration id
    migration_id VARCHAR(255),   -- The migration id (ie path basename without extension)
    applied TIMESTAMPTZ,         -- When this id was applied
    PRIMARY KEY (migration_hash)
);

CREATE TABLE public._pogo_version (
    version INT NOT NULL PRIMARY KEY,
    installed TIMESTAMPTZ
);
