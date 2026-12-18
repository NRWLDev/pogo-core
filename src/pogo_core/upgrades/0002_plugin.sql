-- Track the plugin that owns each migration, '' for the host project.
-- A constant default is a catalogue-only change: no rows are rewritten or updated.
ALTER TABLE public._pogo_migration
ADD COLUMN plugin VARCHAR(255) NOT NULL DEFAULT '';
