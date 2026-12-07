const express = require("express");
const { setupTracing, waitForKafka, pool, isProcessed, markProcessed, createMetrics } = require("./common");

const serviceName = "notification-service";
const workerName = process.env.HOSTNAME || serviceName;
setupTracing(serviceName);

const app = express();
const { registry, processed, failed, processingDuration } = createMetrics(serviceName, workerName);

const SHIPPING_EVENTS_TOPIC = process.env.SHIPPING_EVENTS_TOPIC || "shipping-events";
const DEAD_LETTER_EVENTS_TOPIC = process.env.DEAD_LETTER_EVENTS_TOPIC || "dead-letter-events";
const NOTIFICATION_EVENTS_TOPIC = process.env.NOTIFICATION_EVENTS_TOPIC || "notification-events";
const TIMELINE_EVENTS_TOPIC = process.env.TIMELINE_EVENTS_TOPIC || "timeline-events";

app.get("/metrics", async (_req, res) => {
  res.setHeader("Content-Type", registry.contentType);
  res.end(await registry.metrics());
});

async function start() {
  const kafka = await waitForKafka(serviceName);
  const producer = kafka.producer();
  await producer.connect();

  const consumer = kafka.consumer({ groupId: "notification-service-group" });
  await consumer.connect();
  await consumer.subscribe({ topic: SHIPPING_EVENTS_TOPIC, fromBeginning: true });
  await consumer.subscribe({ topic: DEAD_LETTER_EVENTS_TOPIC, fromBeginning: true });

  await consumer.run({
    eachMessage: async ({ topic, partition, message }) => {
      const msgKey = `${topic}:${partition}:${message.offset}`;
      if (await isProcessed(serviceName, msgKey)) return;

      const event = JSON.parse(message.value.toString());
      const end = processingDuration.labels(serviceName, workerName, event.eventType || "unknown").startTimer();

      try {
        let next;
        if (event.eventType === "shipment.created.v1") {
          next = {
            eventType: "notification.sent.v1",
            orderId: event.orderId,
            channel: "email",
            createdAt: new Date().toISOString(),
            source: serviceName,
            worker: workerName
          };
        } else if (event.eventType === "order.deadlettered.v1") {
          next = {
            eventType: "notification.failed.v1",
            orderId: event.orderId,
            channel: "email",
            createdAt: new Date().toISOString(),
            source: serviceName,
            worker: workerName
          };
        } else {
          return;
        }

        await pool.query(
          "INSERT INTO notifications(order_id, event_type, payload) VALUES($1,$2,$3)",
          [event.orderId, next.eventType, JSON.stringify(next)]
        );

        await producer.send({
          topic: NOTIFICATION_EVENTS_TOPIC,
          messages: [{ key: event.orderId, value: JSON.stringify(next) }],
        });

        await producer.send({
          topic: TIMELINE_EVENTS_TOPIC,
          messages: [{ key: event.orderId, value: JSON.stringify(next) }],
        });

        await markProcessed(serviceName, msgKey);
        processed.labels(serviceName, workerName, next.eventType).inc();
      } catch (err) {
        failed.labels(serviceName, workerName, "runtime").inc();
      } finally {
        end();
      }
    },
  });

  app.listen(3004, () => console.log("notification-service listening on 3004"));
}

start().catch((err) => {
  console.error(err);
  process.exit(1);
});
