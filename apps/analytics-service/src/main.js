const express = require("express");
const { setupTracing, waitForKafka, pool, isProcessed, markProcessed, createMetrics } = require("./common");

const serviceName = "analytics-service";
const workerName = process.env.HOSTNAME || serviceName;
setupTracing(serviceName);

const app = express();
const { registry, processed, failed, processingDuration } = createMetrics(serviceName, workerName);

const TIMELINE_EVENTS_TOPIC = process.env.TIMELINE_EVENTS_TOPIC || "timeline-events";

app.get("/metrics", async (_req, res) => {
  res.setHeader("Content-Type", registry.contentType);
  res.end(await registry.metrics());
});

async function start() {
  const kafka = await waitForKafka(serviceName);
  const consumer = kafka.consumer({ groupId: "analytics-service-group" });
  await consumer.connect();
  await consumer.subscribe({ topic: TIMELINE_EVENTS_TOPIC, fromBeginning: true });

  await consumer.run({
    eachMessage: async ({ topic, partition, message }) => {
      const msgKey = `${topic}:${partition}:${message.offset}`;
      if (await isProcessed(serviceName, msgKey)) return;

      const end = processingDuration.labels(serviceName, workerName, "timeline").startTimer();
      try {
        const event = JSON.parse(message.value.toString());
        await pool.query(
          "INSERT INTO analytics_events(event_type, payload) VALUES($1,$2)",
          [event.eventType, JSON.stringify(event)]
        );
        await markProcessed(serviceName, msgKey);
        processed.labels(serviceName, workerName, event.eventType || "timeline").inc();
      } catch (err) {
        failed.labels(serviceName, workerName, "runtime").inc();
      } finally {
        end();
      }
    },
  });

  app.listen(3005, () => console.log("analytics-service listening on 3005"));
}

start().catch((err) => {
  console.error(err);
  process.exit(1);
});
