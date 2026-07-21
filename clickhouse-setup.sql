CREATE DATABASE IF NOT EXISTS csv_uploads;

CREATE TABLE IF NOT EXISTS csv_uploads.csv_rows (
  id          UUID DEFAULT generateUUIDv4(),
  file_name   String,
  row_number  UInt32,
  row_data    String,
  uploaded_at DateTime DEFAULT now()
) ENGINE = MergeTree()
ORDER BY (file_name, row_number);