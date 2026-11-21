-- One Postgres instance, one database per service (no cross-service access).
CREATE DATABASE auth;
CREATE DATABASE ingest;
CREATE DATABASE jobs;
CREATE DATABASE ocr;
CREATE DATABASE status;
CREATE DATABASE webhooks;
CREATE DATABASE billing;
