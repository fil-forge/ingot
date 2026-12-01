-- +goose Up
-- The hourly sweep pages through accepted intents older than an hour to find
-- the ones nothing references (UnreferencedIntents). Accepted is a passing
-- state, between a blob's accept and the commit that publishes it, so the
-- partial index stays small while most intents are published. It carries the
-- page order, so a pass reads its rows in index order.
CREATE INDEX upload_intents_accepted_idx
    ON ingot.upload_intents (updated_at, space, digest)
    WHERE state = 'accepted';

-- +goose Down
DROP INDEX ingot.upload_intents_accepted_idx;
