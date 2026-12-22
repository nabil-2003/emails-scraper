CREATE TABLE city_records (
  geoname_id BIGINT PRIMARY KEY,
  country_code CHAR(2) NOT NULL REFERENCES countries(country_code),
  name TEXT NOT NULL,
  toponym_name TEXT,
  country_name TEXT,
  latitude DOUBLE PRECISION NOT NULL CHECK (latitude BETWEEN -90 AND 90),
  longitude DOUBLE PRECISION NOT NULL CHECK (longitude BETWEEN -180 AND 180),
  population BIGINT,
  feature_class TEXT NOT NULL,
  feature_code TEXT NOT NULL,
  admin_code1 TEXT,
  admin_code2 TEXT,
  admin_code3 TEXT,
  admin_code4 TEXT,
  admin_name1 TEXT,
  boundary JSONB,
  boundary_available BOOLEAN NOT NULL DEFAULT FALSE,
  provider_record JSONB NOT NULL,
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX city_records_country_name_idx
  ON city_records (country_code, name);

CREATE TABLE city_neighborhoods (
  city_geoname_id BIGINT NOT NULL REFERENCES city_records(geoname_id) ON DELETE CASCADE,
  geoname_id BIGINT NOT NULL,
  name TEXT NOT NULL,
  toponym_name TEXT,
  country_code CHAR(2) NOT NULL,
  latitude DOUBLE PRECISION NOT NULL CHECK (latitude BETWEEN -90 AND 90),
  longitude DOUBLE PRECISION NOT NULL CHECK (longitude BETWEEN -180 AND 180),
  population BIGINT,
  feature_class TEXT NOT NULL,
  feature_code TEXT NOT NULL,
  admin_code1 TEXT,
  admin_code2 TEXT,
  admin_name1 TEXT,
  provider_record JSONB NOT NULL,
  PRIMARY KEY (city_geoname_id, geoname_id)
);

CREATE TABLE city_search_cache (
  country_key TEXT NOT NULL,
  city_key TEXT NOT NULL,
  country_code CHAR(2),
  city_query TEXT NOT NULL,
  status TEXT NOT NULL CHECK (status IN ('resolved', 'ambiguous', 'not_found', 'incomplete')),
  candidate_count BIGINT NOT NULL,
  provider_request_count INTEGER NOT NULL,
  result JSONB NOT NULL,
  fetched_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  PRIMARY KEY (country_key, city_key)
);

CREATE INDEX city_search_cache_fetched_idx
  ON city_search_cache (fetched_at DESC);
