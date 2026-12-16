-- Future migrations must explicitly declare which application schema versions can safely use them.
CREATE TABLE webhook_migration_compatibility (
    version integer PRIMARY KEY REFERENCES webhook_schema_migrations(version),
    min_compatible_version integer NOT NULL CHECK (min_compatible_version >= 6 AND min_compatible_version <= version)
);
