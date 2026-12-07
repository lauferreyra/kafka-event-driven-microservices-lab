const express = require("express");
const { setupTracing, waitForKafka, isProcessed, markProcessed, createMetrics } = require("./common");

const serviceName = "stock-service";
const workerName = process.env.HOSTNAME || serviceName;
setupTracing(serviceName);

const app = express();
const { registry, processed, failed, retries, processingDuration } = createMetrics(serviceName, workerName);

const SUBSCRIBE_TOPIC = process.env.ORDER_EVENTS_TOPIC || "order-events";
const NEXT_TOPIC = process.env.STOCK_EVENTS_TOPIC || "stock-events";
const TIMELINE_TOPIC = process.env.TIMELINE_EVENTS_TOPIC || "timeline-events";
const RETRY_TOPIC = process.env.RETRY_EVENTS_TOPIC || "retry-events";
const DLQ_TOPIC = process.env.DEAD_LETTER_EVENTS_TOPIC || "dead-letter-events";
const MAX_RETRIES = Number(process.env.MAX_RETRIES || 3);

app.get("/metrics", async (_req, res) => {
  res.setHeader("Content-Type", registry.contentType);
  res.end(await registry.metrics());
});

async function start() {
  const kafka = await waitForKafka(serviceName);
  const producer = kafka.producer();
  await producer.connect();

  const consumer = kafka.consumer({ groupId: "stock-service-group" });
  await consumer.connect();
  await consumer.subscribe({ topic: SUBSCRIBE_TOPIC, fromBeginning: true });

  await consumer.run({
    eachMessage: async ({ topic, partition, message }) => {
      const msgKey = `${topic}:${partition}:${message.offset}`;
      if (await isProcessed(serviceName, msgKey)) return;

      const event = JSON.parse(message.value.toString());
      if (event.eventType !== "order.created.v1") return;
      const attempt = Number(message.headers?.attempt?.toString() || "0");
      const end = processingDuration.labels(serviceName, workerName, event.eventType || "unknown").startTimer();

      try {
        if (event.failStock) {
          if (attempt < MAX_RETRIES) {
            const retryEvent = {
              eventType: "stock.retrying.v1",
              orderId: event.orderId,
              attempt: attempt + 1,
              createdAt: new Date().toISOString(),
              source: serviceName,
              worker: workerName
            };

            await producer.send({
              topic: TIMELINE_TOPIC,
              messages: [{ key: event.orderId, value: JSON.stringify(retryEvent) }]
            });

            await producer.send({
              topic: RETRY_TOPIC,
              messages: [{
                key: event.orderId,
                value: JSON.stringify({
                  targetTopic: SUBSCRIBE_TOPIC,
                  attempt: attempt + 1,
                  retryAfterMs: Number(process.env.RETRY_DELAY_MS || 4000),
                  event,
                  sourceService: serviceName
                })
              }]
            });

            retries.labels(serviceName, workerName, "failStock").inc();
          } else {
            const failEvt = {
              eventType: "stock.failed.v1",
              orderId: event.orderId,
              createdAt: new Date().toISOString(),
              source: serviceName,
              worker: workerName,
              error: "stock failed"
            };
            await producer.send({
              topic: TIMELINE_TOPIC,
              messages: [{ key: event.orderId, value: JSON.stringify(failEvt) }]
            });
            await producer.send({
              topic: DLQ_TOPIC,
              messages: [{
                key: event.orderId,
                value: JSON.stringify({
                  eventType: "order.deadlettered.v1",
                  orderId: event.orderId,
                  failedStage: serviceName,
                  createdAt: new Date().toISOString(),
                  source: serviceName,
                  worker: workerName,
                  error: "stock failed"
                })
              }]
            });
            failed.labels(serviceName, workerName, "stock").inc();
          }
        } else {
          const next = {
            eventType: "stock.reserved.v1",
            orderId: event.orderId,
            createdAt: new Date().toISOString(),
            source: serviceName,
            worker: workerName, customerId: event.customerId, items: event.items, failPayment: event.failPayment
          };

          await producer.send({
            topic: NEXT_TOPIC,
            messages: [{ key: event.orderId, value: JSON.stringify(next) }],
          });

          await producer.send({
            topic: TIMELINE_TOPIC,
            messages: [{ key: event.orderId, value: JSON.stringify(next) }],
          });

          processed.labels(serviceName, workerName, "stock.reserved.v1").inc();
        }

        await markProcessed(serviceName, msgKey);
      } catch (err) {
        failed.labels(serviceName, workerName, "runtime").inc();
        console.error(err);
      } finally {
        end();
      }
    },
  });

  app.listen(3001, () => console.log("stock-service listening on 3001"));
}

start().catch((err) => {
  console.error(err);
  process.exit(1);
});
