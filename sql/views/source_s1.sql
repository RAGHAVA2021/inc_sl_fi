-- Ordinary views read current underlying data; deploy after initial table creation.
CREATE OR REPLACE VIEW {{catalog}}.{{views_schema}}.source_s1 AS
SELECT * FROM {{catalog}}.{{silver_schema}}.s1
