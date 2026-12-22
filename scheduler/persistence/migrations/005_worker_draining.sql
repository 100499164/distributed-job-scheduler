-- A stopping worker may still have a claim held open, possibly by another scheduler.
ALTER TABLE workers ADD COLUMN draining BOOLEAN NOT NULL DEFAULT false;
