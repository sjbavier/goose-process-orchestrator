-- Forward-only: record how a recipe's instructions reached the worker.
-- '' = never recorded / feature disabled; otherwise 'native', 'none' or
-- 'prompt-prefix'. Never edit an applied migration.
ALTER TABLE tasks ADD COLUMN instructions_mechanism TEXT NOT NULL DEFAULT '';
