const fs = require('fs');
const path = require('path');
const dotenv = require('dotenv');
const express = require('express');
const multer = require('multer');
const Papa = require('papaparse');
const { createClient } = require('@clickhouse/client');
const cors = require('cors');
const crypto = require('crypto');
const { Kafka } = require('kafkajs');

dotenv.config({ path: path.join(__dirname, '.env'), override: true });
const envFile = (() => {
  try {
    return dotenv.parse(fs.readFileSync(path.join(__dirname, '.env'), 'utf8'));
  } catch (error) {
    return {};
  }
})();

function normalizeEnv(value) {
  if (typeof value !== 'string') {
    return undefined;
  }
  const normalized = value.trim().toLowerCase();
  if (!normalized || ['none', 'null', 'undefined'].includes(normalized)) {
    return undefined;
  }
  return value.trim();
}

function getEnv(name, fallback) {
  const rawValue = normalizeEnv(process.env[name]);
  if (rawValue !== undefined) {
    return rawValue;
  }
  const fileValue = normalizeEnv(envFile[name]);
  return fileValue !== undefined ? fileValue : fallback;
}

const app = express();
app.use(cors({ origin: true, allowedHeaders: ['Content-Type', 'x-api-key'] }));
app.use(express.json());
app.use(express.urlencoded({ extended: true }));
const upload = multer({ storage: multer.memoryStorage() });

const BATCH_SIZE = Number(getEnv('BATCH_SIZE', '10')) || 10;
const KAFKA_TOPIC = getEnv('KAFKA_TOPIC', 'csv-rows');
const KAFKA_PARTITIONS = Number(getEnv('KAFKA_PARTITIONS', '2')) || 2;
const CLICKHOUSE_DATABASE = getEnv('CLICKHOUSE_DATABASE', 'csv_uploads');
const CLICKHOUSE_URL = getEnv('CLICKHOUSE_URL', 'http://localhost:8123');
const CLICKHOUSE_ADMIN_USER = getEnv('CLICKHOUSE_ADMIN_USER', 'default');
const CLICKHOUSE_ADMIN_PASSWORD = getEnv('CLICKHOUSE_ADMIN_PASSWORD', '');
const CLICKHOUSE_USER = getEnv('CLICKHOUSE_USER', 'app');
const CLICKHOUSE_PASSWORD = getEnv('CLICKHOUSE_PASSWORD', 'clickhouse123');
const CLICKHOUSE_TABLE_PREFIX = getEnv('CLICKHOUSE_TABLE', 'csv_rows');
const KAFKA_BROKER = getEnv('KAFKA_BROKER', 'localhost:9092');
const API_KEY = getEnv('API_KEY', 'supersecret123');
const PORT = Number(getEnv('PORT', '3001')) || 3001;
const MAX_RETRIES = Number(getEnv('MAX_RETRIES', '5')) || 5;
const BASE_RETRY_DELAY_MS = Number(getEnv('BASE_RETRY_DELAY_MS', '1000')) || 1000;

const jobs = new Map();

const clickhouse = createClient({
  url: CLICKHOUSE_URL,
  username: CLICKHOUSE_USER,
  password: CLICKHOUSE_PASSWORD,
});
const clickhouseAdmin = createClient({
  url: CLICKHOUSE_URL,
  username: CLICKHOUSE_ADMIN_USER,
  password: CLICKHOUSE_ADMIN_PASSWORD,
});

const kafka = new Kafka({
  clientId: 'csv-uploader',
  brokers: [KAFKA_BROKER],
  retry: {
    initialRetryTime: 300,
    retries: MAX_RETRIES,
  },
});

const producer = kafka.producer();
const KAFKA_CONSUMER_GROUP = getEnv('KAFKA_CONSUMER_GROUP', 'csv-to-clickhouse');
const consumer1 = kafka.consumer({ groupId: KAFKA_CONSUMER_GROUP });
const consumer2 = kafka.consumer({ groupId: KAFKA_CONSUMER_GROUP });
const kafkaAdmin = kafka.admin();

function requireApiKey(req, res, next) {
  if (!API_KEY) {
    return next();
  }
  const key = req.headers['x-api-key'];
  if (key !== API_KEY) {
    return res.status(401).json({ error: 'Unauthorized' });
  }
  return next();
}

app.use(['/api/upload', '/api/status/:jobId'], requireApiKey);

log(`API key auth ${API_KEY ? 'enabled' : 'disabled'}`);

function log(message) {
  console.log(`[csv-upload] ${new Date().toISOString()} - ${message}`);
}

function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

async function retryWithBackoff(fn, name, retries = MAX_RETRIES, delay = BASE_RETRY_DELAY_MS) {
  let attempt = 0;
  while (true) {
    try {
      return await fn();
    } catch (err) {
      attempt += 1;
      if (attempt >= retries) {
        const message = `Failed after ${attempt} attempt(s) to ${name}: ${err.message}`;
        log(message);
        throw new Error(message);
      }
      const nextDelay = Math.round(delay * Math.pow(1.5, attempt - 1));
      log(`Retrying ${name} (${attempt}/${retries}) after ${nextDelay}ms: ${err.message}`);
      await sleep(nextDelay);
    }
  }
}

function normalizeFileBase(fileName) {
  const base = fileName.replace(/\.csv$/i, '');
  return base.replace(/[^a-zA-Z0-9_]/g, '_').toLowerCase();
}

function toFileTableName(fileName, prefix, jobId) {
  const cleaned = normalizeFileBase(fileName);
  const sanitizedJobId = String(jobId).replace(/-/g, '_');
  return `${CLICKHOUSE_DATABASE}.${prefix}_${cleaned}_${sanitizedJobId}`;
}

function toPartitionTableName(fileName, prefix, partition, jobId) {
  const cleaned = normalizeFileBase(fileName);
  const sanitizedJobId = String(jobId).replace(/-/g, '_');
  const consumerSuffix = partition === 0 ? 'consumer1' : 'consumer2';
  return `${CLICKHOUSE_DATABASE}.${prefix}_${cleaned}_${sanitizedJobId}_${consumerSuffix}`;
}

function isCsvFile(fileName) {
  return typeof fileName === 'string' && fileName.toLowerCase().endsWith('.csv');
}

function validateParsedCsv(parsed) {
  if (!parsed) {
    return 'CSV parsing failed.';
  }
  if (parsed.errors && parsed.errors.length > 0) {
    return parsed.errors.map((error) => error.message || error.type).join('; ');
  }
  if (!Array.isArray(parsed.meta.fields) || parsed.meta.fields.length === 0) {
    return 'CSV file must include a header row.';
  }
  if (!Array.isArray(parsed.data) || parsed.data.length === 0) {
    return 'CSV file contains no data rows.';
  }
  const headers = parsed.meta.fields;
  const invalidRow = parsed.data.find((row) => {
    if (!row || typeof row !== 'object') {
      return true;
    }
    return headers.some((header) => !Object.prototype.hasOwnProperty.call(row, header));
  });
  if (invalidRow) {
    return 'CSV contains malformed rows or missing columns.';
  }
  return null;
}

async function processKafkaBatch(consumerLabel, message, partition) {
  if (!message || !message.value) {
    return;
  }

  let batch;
  try {
    batch = JSON.parse(message.value.toString('utf-8'));
  } catch (err) {
    log(`Skipping invalid Kafka message in ${consumerLabel}: ${err.message}`);
    return;
  }

  const { jobId, fileName, totalBatches, rows } = batch;
  const job = jobs.get(jobId);
  if (!job) {
    log(`Skipping Kafka batch for unknown jobId=${jobId} in ${consumerLabel}`);
    return;
  }

  const table = toPartitionTableName(fileName, CLICKHOUSE_TABLE_PREFIX, partition, jobId);
  log(`${consumerLabel} ingesting batch for job=${jobId}, partition=${partition}, table=${table}`);

  try {
    await retryWithBackoff(async () => {
      await clickhouse.insert({
        table,
        values: rows,
        format: 'JSONEachRow',
      });
    }, `insert rows for job ${jobId} in ${consumerLabel}`);

    log(`${consumerLabel} rows inserted for job=${jobId}, count=${rows.length}`);

    const updated = jobs.get(jobId);
    if (updated) {
      updated.processedBatches += 1;
      updated.insertedCount += rows.length;

      if (updated.processedBatches >= totalBatches) {
        updated.status = 'completed';
        log(`Upload completed for job=${jobId}`);
      }
      jobs.set(jobId, updated);
    }
  } catch (err) {
    log(`Failed to process Kafka batch for job=${jobId} in ${consumerLabel}: ${err.message}`);
    jobs.set(jobId, { ...job, status: 'failed', error: err.message });
  }
}

async function ensureFileTables(fileName, jobId) {
  const table1 = toPartitionTableName(fileName, CLICKHOUSE_TABLE_PREFIX, 0, jobId);
  const table2 = toPartitionTableName(fileName, CLICKHOUSE_TABLE_PREFIX, 1, jobId);

  await retryWithBackoff(async () => {
    await clickhouse.command({
      query: `CREATE TABLE IF NOT EXISTS ${table1} (
        id UUID DEFAULT generateUUIDv4(),
        file_name String,
        row_number UInt32,
        row_data String,
        uploaded_at DateTime DEFAULT now()
      ) ENGINE = MergeTree()
      ORDER BY (row_number)`,
    });
    await clickhouse.command({
      query: `CREATE TABLE IF NOT EXISTS ${table2} (
        id UUID DEFAULT generateUUIDv4(),
        file_name String,
        row_number UInt32,
        row_data String,
        uploaded_at DateTime DEFAULT now()
      ) ENGINE = MergeTree()
      ORDER BY (row_number)`,
    });
    log(`ClickHouse tables ensured: ${table1}, ${table2}`);
  }, `ensure tables for ${fileName}`);
}

async function ensureClickHouseSchema() {
  log('Ensuring ClickHouse database exists');
  await retryWithBackoff(async () => {
    await clickhouseAdmin.command({ query: `CREATE DATABASE IF NOT EXISTS ${CLICKHOUSE_DATABASE}` });
    log(`ClickHouse database ensured: ${CLICKHOUSE_DATABASE}`);

    const manageAppUser = CLICKHOUSE_USER !== CLICKHOUSE_ADMIN_USER;
    if (manageAppUser) {
      await clickhouseAdmin.command({
        query: `CREATE USER IF NOT EXISTS ${CLICKHOUSE_USER} IDENTIFIED WITH plaintext_password BY '${CLICKHOUSE_PASSWORD.replace(/'/g, "''")}'`,
      });
      await clickhouseAdmin.command({
        query: `ALTER USER ${CLICKHOUSE_USER} IDENTIFIED WITH plaintext_password BY '${CLICKHOUSE_PASSWORD.replace(/'/g, "''")}'`,
      });
      await clickhouseAdmin.command({
        query: `GRANT ALL ON ${CLICKHOUSE_DATABASE}.* TO ${CLICKHOUSE_USER}`,
      });
      log(`ClickHouse application user ensured: ${CLICKHOUSE_USER}`);
    } else {
      log(`Skipping ClickHouse user management for admin user ${CLICKHOUSE_ADMIN_USER}`);
    }
  }, 'ensure ClickHouse schema');
}

async function ensureKafkaTopic() {
  log(`Checking Kafka topic: ${KAFKA_TOPIC}`);
  await retryWithBackoff(async () => {
    const topics = await kafkaAdmin.listTopics();
    if (!topics.includes(KAFKA_TOPIC)) {
      const created = await kafkaAdmin.createTopics({
        topics: [{ topic: KAFKA_TOPIC, numPartitions: 2, replicationFactor: 1 }],
        waitForLeaders: true,
      });
      if (created) {
        log(`Kafka topic created: ${KAFKA_TOPIC}`);
      } else {
        log(`Kafka topic was not created: ${KAFKA_TOPIC}`);
      }
      return;
    }

    const metadata = await kafkaAdmin.fetchTopicMetadata({ topics: [KAFKA_TOPIC] });
    const currentPartitions = metadata.topics[0]?.partitions?.length || 0;
    if (currentPartitions < KAFKA_PARTITIONS) {
      await kafkaAdmin.createPartitions({
        topicPartitions: [{ topic: KAFKA_TOPIC, count: KAFKA_PARTITIONS }],
      });
      log(`Kafka topic partition count increased to ${KAFKA_PARTITIONS}: ${KAFKA_TOPIC}`);
    } else {
      log(`Kafka topic already exists with ${currentPartitions} partition(s): ${KAFKA_TOPIC}`);
    }
  }, 'ensure Kafka topic');
}

app.post('/api/upload', upload.single('file'), async (req, res) => {
  try {
    if (!req.file) {
      return res.status(400).json({ error: 'No file uploaded.' });
    }
    if (!isCsvFile(req.file.originalname)) {
      return res.status(400).json({ error: 'File must be a .csv.' });
    }

    log(`CSV received: ${req.file.originalname}`);
    const csvText = req.file.buffer.toString('utf-8');
    const parsed = Papa.parse(csvText, {
      header: true,
      skipEmptyLines: true,
      transformHeader: (header) => header.trim(),
    });

    const validationError = validateParsedCsv(parsed);
    if (validationError) {
      log(`CSV validation failed: ${validationError}`);
      return res.status(400).json({ error: validationError });
    }

    const fileName = req.file.originalname;
    await ensureFileTables(fileName);

    const rows = parsed.data;
    if (rows.length === 0) {
      return res.status(400).json({ error: 'CSV file contains no valid rows.' });
    }

    const jobId = crypto.randomUUID();
    await ensureFileTables(fileName, jobId);

    const partitionRows = [[], []];
    const halfPoint = Math.ceil(rows.length / 2);

    rows.forEach((row, rowIndex) => {
      const partition = rowIndex < halfPoint ? 0 : 1;
      partitionRows[partition].push({
        file_name: fileName,
        row_number: rowIndex + 1,
        row_data: JSON.stringify(row),
      });
    });

    const messages = partitionRows.map((rowsForPartition, partition) => {
      if (rowsForPartition.length === 0) {
        return null;
      }
      return {
        key: `${jobId}-${partition}`,
        value: JSON.stringify({
          jobId,
          fileName,
          partition,
          totalBatches: partitionRows.filter((r) => r.length > 0).length,
          rows: rowsForPartition,
        }),
        partition,
      };
    }).filter(Boolean);

    log(`Rows parsed: ${rows.length} rows into ${messages.length} partition message(s)`);
    jobs.set(jobId, {
      status: 'loading',
      fileName,
      totalBatches: messages.length,
      processedBatches: 0,
      insertedCount: 0,
      error: null,
    });

    res.status(202).json({ jobId, status: 'loading', totalBatches: messages.length });

    await retryWithBackoff(async () => {
      await producer.send({
        topic: KAFKA_TOPIC,
        messages,
      });
    }, 'publish CSV partition batches to Kafka');
    log(`Published ${messages.length} partitioned batch message(s) for job=${jobId}`);
  } catch (err) {
    log(`Upload failed: ${err.message}`);
    return res.status(500).json({ error: `Upload failed: ${err.message}` });
  }
});

app.get('/api/status/:jobId', (req, res) => {
  const job = jobs.get(req.params.jobId);
  if (!job) {
    return res.status(404).json({ error: 'No job found with that ID.' });
  }
  res.json({ jobId: req.params.jobId, ...job });
});

app.delete('/api/clear-data', requireApiKey, async (req, res) => {
  try {
    const queryResult = await clickhouse.query({
      query: `SELECT name FROM system.tables WHERE database='${CLICKHOUSE_DATABASE}' AND name LIKE '${CLICKHOUSE_TABLE_PREFIX}_%' FORMAT JSONEachRow`,
    });
    const resultJson = await queryResult.json();
    const rows = Array.isArray(resultJson.data) ? resultJson.data : resultJson;
    let cleared = 0;

    for (const row of rows) {
      const tableName = row.name || row[0];
      if (!tableName) {
        continue;
      }
      await clickhouse.command({
        query: `TRUNCATE TABLE ${CLICKHOUSE_DATABASE}.\`${tableName}\``,
      });
      cleared += 1;
    }

    jobs.clear();
    res.json({ status: 'ok', cleared });
  } catch (err) {
    log(`Failed to clear ClickHouse data: ${err.message}`);
    res.status(500).json({ error: `Failed to clear data: ${err.message}` });
  }
});

app.get('/api/health', (req, res) => {
  res.json({ status: 'ok' });
});

app.get('/', (req, res) => {
  res.sendFile(path.join(__dirname, 'csv.html'));
});

app.use((err, req, res, next) => {
  console.error('Unhandled request error:', err);
  res.status(500).json({ error: 'Server error: ' + err.message });
});

async function startConsumers() {
  log('Starting Kafka primary consumer');
  await retryWithBackoff(async () => {
    await consumer1.connect();
    await consumer1.subscribe({ topic: KAFKA_TOPIC, fromBeginning: false });
  }, 'connect Kafka primary consumer');

  log('Starting Kafka secondary consumer');
  await retryWithBackoff(async () => {
    await consumer2.connect();
    await consumer2.subscribe({ topic: KAFKA_TOPIC, fromBeginning: false });
  }, 'connect Kafka secondary consumer');

  await consumer1.run({
    eachMessage: async ({ partition, message }) => {
      await processKafkaBatch('Consumer 1', message, partition);
    },
  });

  await consumer2.run({
    eachMessage: async ({ partition, message }) => {
      await processKafkaBatch('Consumer 2', message, partition);
    },
  });
}

async function shutdown() {
  log('Shutting down services');
  try {
    await consumer1.disconnect();
    log('Kafka primary consumer disconnected');
  } catch (err) {
    log(`Kafka primary consumer disconnect failed: ${err.message}`);
  }
  try {
    await consumer2.disconnect();
    log('Kafka secondary consumer disconnected');
  } catch (err) {
    log(`Kafka secondary consumer disconnect failed: ${err.message}`);
  }
  try {
    await producer.disconnect();
    log('Kafka producer disconnected');
  } catch (err) {
    log(`Kafka producer disconnect failed: ${err.message}`);
  }
  try {
    await kafkaAdmin.disconnect();
    log('Kafka admin disconnected');
  } catch (err) {
    log(`Kafka admin disconnect failed: ${err.message}`);
  }
}

async function start() {
  process.on('unhandledRejection', (reason) => {
    console.error('Unhandled rejection:', reason);
  });
  process.on('uncaughtException', (error) => {
    console.error('Uncaught exception:', error);
    process.exit(1);
  });

  process.on('SIGINT', async () => {
    log('Shutdown requested (SIGINT)');
    await shutdown();
    process.exit(0);
  });
  process.on('SIGTERM', async () => {
    log('Shutdown requested (SIGTERM)');
    await shutdown();
    process.exit(0);
  });

  log('Starting backend');
  log(`ClickHouse URL: ${CLICKHOUSE_URL}`);
  log(`Kafka broker: ${KAFKA_BROKER}`);

  await retryWithBackoff(async () => {
    await clickhouseAdmin.command({ query: 'SELECT 1' });
  }, 'verify ClickHouse connectivity');
  log('ClickHouse connected as admin');

  await ensureClickHouseSchema();
  log('ClickHouse schema ready');

  await retryWithBackoff(async () => {
    await kafkaAdmin.connect();
  }, 'connect Kafka admin');
  log('Kafka admin connected');

  await ensureKafkaTopic();

  await retryWithBackoff(async () => {
    await producer.connect();
  }, 'connect Kafka producer');
  log('Kafka producer connected');

  await startConsumers();
  log('Kafka consumers connected');

  app.listen(PORT, () => {
    log(`Server started on http://localhost:${PORT}`);
  });
}

start().catch((err) => {
  console.error('Failed to start server:', err.message);
  process.exit(1);
});