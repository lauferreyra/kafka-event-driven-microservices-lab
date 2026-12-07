const express = require("express");
const { setupTracing, waitForKafka, isProcessed, markProcessed, createMetrics } = require("./common");

const serviceName = "shipping-service";
const workerName = process.env.HOSTNAME || serviceName;
setupTracing(serviceName);

const app = express();
const { registry, processed, failed, processingDuration } = createMetrics(serviceName, workerName);

const PAYMENT_EVENTS_TOPIC = process.env.PAYMENT_EVENTS_TOPIC || "payment-events";
const SHIPPING_EVENTS_TOPIC = process.env.SHIPPING_EVENTS_TOPIC || "shipping-events";
const TIMELINE_EVENTS_TOPIC = process.env.TIMELINE_EVENTS_TOPIC || "timeline-events";

app.get("/metrics", async (_req, res) => {
  res.setHeader("Content-Type", registry.contentType);
  res.end(await registry.metrics());
});

async function start() {
  const kafka = await waitForKafka(serviceName);
  const producer = kafka.producer();
  await producer.connect();

  const consumer = kafka.consumer({ groupId: "shipping-service-group" });
  await consumer.connect();
  await consumer.subscribe({ topic: PAYMENT_EVENTS_TOPIC, fromBeginning: true });

  await consumer.run({
    eachMessage: async ({ topic, partition, message }) => {
      const msgKey = `${topic}:${partition}:${message.offset}`;
      if (await isProcessed(serviceName, msgKey)) return;

      const event = JSON.parse(message.value.toString());
      if (event.eventType !== "payment.approved.v1") return;
      const end = processingDuration.labels(serviceName, workerName, event.eventType).startTimer();

      try {
        const next = {
          eventType: "shipment.created.v1",
          orderId: event.orderId,
          shipmentId: `SHP-${event.orderId.slice(0, 8)}`,
          createdAt: new Date().toISOString(),
          source: serviceName,
          worker: workerName
        };

        await producer.send({
          topic: SHIPPING_EVENTS_TOPIC,
          messages: [{ key: event.orderId, value: JSON.stringify(next) }],
        });

        await producer.send({
          topic: TIMELINE_EVENTS_TOPIC,
          messages: [{ key: event.orderId, value: JSON.stringify(next) }],
        });

        await markProcessed(serviceName, msgKey);
        processed.labels(serviceName, workerName, "shipment.created.v1").inc();
      } catch (err) {
        failed.labels(serviceName, workerName, "runtime").inc();
      } finally {
        end();
      }
    },
  });

  app.listen(3003, () => console.log("shipping-service listening on 3003"));
}

start().catch((err) => {
  console.error(err);
  process.exit(1);
});
