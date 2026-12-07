const express = require("express");
const { setupTracing, waitForKafka, createMetrics } = require("./common");

const serviceName = "retry-relay";
const workerName = process.env.HOSTNAME || serviceName;
setupTracing(serviceName);

const app = express();
const { registry, processed, failed, processingDuration } = createMetrics(serviceName, workerName);

const RETRY_EVENTS_TOPIC = process.env.RETRY_EVENTS_TOPIC || "retry-events";

app.get("/metrics", async (_req, res) => {
  res.setHeader("Content-Type", registry.contentType);
  res.end(await registry.metrics());
});

async function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

async function start() {
  const kafka = await waitForKafka(serviceName);
  const producer = kafka.producer();
  await producer.connect();

  const consumer = kafka.consumer({ groupId: "retry-relay-group" });
  await consumer.connect();
  await consumer.subscribe({ topic: RETRY_EVENTS_TOPIC, fromBeginning: true });

  await consumer.run({
    eachMessage: async ({ message }) => {
      const end = processingDuration.labels(serviceName, workerName, "retry").startTimer();
      try {
        const wrapper = JSON.parse(message.value.toString());
        await sleep(wrapper.retryAfterMs || 4000);

        await producer.send({
          topic: wrapper.targetTopic,
          messages: [{
            key: wrapper.event.orderId,
            value: JSON.stringify(wrapper.event),
            headers: { attempt: String(wrapper.attempt || 1) },
          }],
        });

        processed.labels(serviceName, workerName, "retry_reinjected").inc();
      } catch (err) {
        failed.labels(serviceName, workerName, "runtime").inc();
      } finally {
        end();
      }
    },
  });

  app.listen(3006, () => console.log("retry-relay listening on 3006"));
}

start().catch((err) => {
  console.error(err);
  process.exit(1);
});
