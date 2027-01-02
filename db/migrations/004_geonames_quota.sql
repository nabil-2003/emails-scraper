CREATE TABLE geonames_credit_reservations (
  reservation_id BIGSERIAL PRIMARY KEY,
  account_key CHAR(64) NOT NULL,
  reserved_at TIMESTAMPTZ NOT NULL
);

CREATE INDEX geonames_credit_reservations_account_time_idx
  ON geonames_credit_reservations (account_key, reserved_at);

CREATE INDEX geonames_credit_reservations_expiry_idx
  ON geonames_credit_reservations (reserved_at, reservation_id);
