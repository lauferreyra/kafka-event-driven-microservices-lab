const { Kafka } = require("kafkajs");
const { Pool } = require("pg");
const client = require("prom-client");
const { NodeSDK } = require("@opentelemetry/sdk-node");
const { OTLPTraceExporter } = require("@opentelemetry/exporter-trace-otlp-http");
const { Resource } = require("@opentelemetry/resources");
const { SemanticResourceAttributes } = require("@opentelemetry/semantic-conventions");

let tracingStarted = false;
function setupTracing(serviceName) {
  if (tracingStarted) return;
  tracingStarted = true;
  const sdk = new NodeSDK({
    resource: new Resource({
      [SemanticResourceAttributes.SERVICE_NAME]: serviceName,
    }),
    traceExporter: new OTLPTraceExporter({
      url: "http://otel-collector:4318/v1/traces",
    }),
  });
  try {
    sdk.start();
    console.log(`Tracing started for ${serviceName}`);
  } catch (err) {
    console.error("Tracing error:", err);
  }
}

function createKafka(clientId) {
  return new Kafka({
    clientId,
    brokers: [process.env.KAFKA_BROKER || "kafka:9092"],
  });
}

async function waitForKafka(clientId) {
  while (true) {
    try {
      const kafka = createKafka(clientId);
      const admin = kafka.admin();
      await admin.connect();
      await admin.disconnect();
      return kafka;
    } catch {
      console.log(`[${clientId}] waiting for Kafka...`);
      await new Promise((r) => setTimeout(r, 2000));
    }
  }
}

const pool = new Pool({ connectionString: process.env.DATABASE_URL });

async function isProcessed(serviceName, messageKey) {
  const result = await pool.query(
    "SELECT 1 FROM processed_messages WHERE service_name = $1 AND message_key = $2",
    [serviceName, messageKey]
  );
  return (result.rowCount || 0) > 0;
}

async function markProcessed(serviceName, messageKey) {
  await pool.query(
    "INSERT INTO processed_messages(service_name, message_key) VALUES($1, $2) ON CONFLICT DO NOTHING",
    [serviceName, messageKey]
  );
}

function createMetrics(serviceName, workerName) {
  const registry = new client.Registry();
  client.collectDefaultMetrics({ register: registry });

  const commonLabels = { service_name: serviceName, worker_name: workerName };

  const processed = new client.Counter({
    name: "app_messages_processed_total",
    help: "Processed messages",
    labelNames: ["service_name", "worker_name", "event_type"],
    registers: [registry],
  });

  const failed = new client.Counter({
    name: "app_messages_failed_total",
    help: "Failed messages",
    labelNames: ["service_name", "worker_name", "stage"],
    registers: [registry],
  });

  const retries = new client.Counter({
    name: "app_retries_total",
    help: "Retries emitted",
    labelNames: ["service_name", "worker_name", "stage"],
    registers: [registry],
  });

  const processingDuration = new client.Histogram({
    name: "app_processing_duration_seconds",
    help: "Message processing duration",
    labelNames: ["service_name", "worker_name", "event_type"],
    buckets: [0.01, 0.05, 0.1, 0.25, 0.5, 1, 2, 5],
    registers: [registry],
  });

  return { registry, processed, failed, retries, processingDuration, commonLabels };
}

module.exports = { setupTracing, waitForKafka, pool, isProcessed, markProcessed, createMetrics };
