const express = require("express");
const cors = require("cors");
const { v4: uuid } = require("uuid");
const { setupTracing, waitForKafka, pool, createMetrics } = require("./common");

const serviceName = "order-api";
const workerName = process.env.HOSTNAME || "order-api";
setupTracing(serviceName);

const app = express();
app.use(cors({ origin: "http://localhost:3001" }));
app.use(express.json());

const { registry, processed, failed, processingDuration } = createMetrics(serviceName, workerName);
const ORDER_EVENTS_TOPIC = process.env.ORDER_EVENTS_TOPIC || "order-events";
const TIMELINE_EVENTS_TOPIC = process.env.TIMELINE_EVENTS_TOPIC || "timeline-events";
const clients = [];
const timelineCache = [];
let producer;

const progressMap = {
  "order.created.v1": 10,
  "stock.retrying.v1": 20,
  "stock.reserved.v1": 30,
  "payment.retrying.v1": 45,
  "payment.approved.v1": 60,
  "shipment.created.v1": 80,
  "notification.sent.v1": 100,
  "stock.failed.v1": 100,
  "payment.failed.v1": 100,
  "order.deadlettered.v1": 100,
  "notification.failed.v1": 100
};

function broadcast(event) {
  for (const client of clients) {
    client.write(`data: ${JSON.stringify(event)}\n\n`);
  }
}

app.get("/metrics", async (_req, res) => {
  res.setHeader("Content-Type", registry.contentType);
  res.end(await registry.metrics());
});

app.get("/orders", async (_req, res) => {
  const result = await pool.query("SELECT * FROM orders ORDER BY created_at DESC LIMIT 100");
  res.json(result.rows);
});

app.get("/webhooks", async (_req, res) => {
  try {
    const response = await fetch("http://webhook-receiver:4000/received");
    const data = await response.json();
    res.json(data);
  } catch {
    res.json([]);
  }
});

app.get("/events/stream", (req, res) => {
  res.setHeader("Content-Type", "text/event-stream");
  res.setHeader("Cache-Control", "no-cache");
  res.setHeader("Connection", "keep-alive");
  clients.push(res);
  for (const item of timelineCache.slice(-100)) {
    res.write(`data: ${JSON.stringify(item)}\n\n`);
  }
  req.on("close", () => {
    const idx = clients.indexOf(res);
    if (idx !== -1) clients.splice(idx, 1);
  });
});

app.post("/orders", async (req, res) => {
  const end = processingDuration.labels(serviceName, workerName, "http_create_order").startTimer();
  try {
    const orderId = uuid();
    const customerId = req.body.customerId || "customer-1";
    const items = req.body.items || [{ sku: "SKU-1", qty: 1 }];
    const failStock = req.body.failStock === true;
    const failPayment = req.body.failPayment === true;

    const event = {
      eventType: "order.created.v1",
      orderId,
      customerId,
      items,
      failStock,
      failPayment,
      createdAt: new Date().toISOString(),
      source: serviceName,
      worker: workerName
    };

    await pool.query(
      "INSERT INTO orders(id, customer_id, items, status, fail_stock, fail_payment, progress) VALUES($1,$2,$3,$4,$5,$6,$7)",
      [orderId, customerId, JSON.stringify(items), "CREATED", failStock, failPayment, 10]
    );

    await producer.send({
      topic: ORDER_EVENTS_TOPIC,
      messages: [{ key: orderId, value: JSON.stringify(event) }],
    });

    await producer.send({
      topic: TIMELINE_EVENTS_TOPIC,
      messages: [{ key: orderId, value: JSON.stringify(event) }],
    });

    processed.labels(serviceName, workerName, "order.created.v1").inc();
    res.json({ orderId });
  } catch (err) {
    failed.labels(serviceName, workerName, "http_create_order").inc();
    res.status(500).json({ error: "cannot create order" });
  } finally {
    end();
  }
});

async function start() {
  const kafka = await waitForKafka(serviceName);
  producer = kafka.producer();
  await producer.connect();

  const consumer = kafka.consumer({ groupId: "order-api-timeline-group" });
  await consumer.connect();
  await consumer.subscribe({ topic: TIMELINE_EVENTS_TOPIC, fromBeginning: true });

  await consumer.run({
    eachMessage: async ({ message }) => {
      const event = JSON.parse(message.value.toString());
      const end = processingDuration.labels(serviceName, workerName, event.eventType || "unknown").startTimer();
      try {
        timelineCache.unshift(event);
        if (timelineCache.length > 200) timelineCache.pop();

        await pool.query(
          "INSERT INTO order_timeline(order_id, event_type, payload) VALUES($1,$2,$3)",
          [event.orderId, event.eventType, JSON.stringify(event)]
        );

        const statusMap = {
          "order.created.v1": "CREATED",
          "stock.retrying.v1": "RETRYING_STOCK",
          "stock.reserved.v1": "STOCK_RESERVED",
          "stock.failed.v1": "STOCK_FAILED",
          "payment.retrying.v1": "RETRYING_PAYMENT",
          "payment.approved.v1": "PAID",
          "payment.failed.v1": "PAYMENT_FAILED",
          "shipment.created.v1": "SHIPPING_CREATED",
          "notification.sent.v1": "NOTIFIED",
          "notification.failed.v1": "FAILED_NOTIFIED",
          "order.deadlettered.v1": "DEAD_LETTER"
        };

        const progress = progressMap[event.eventType] || 0;
        if (statusMap[event.eventType]) {
          await pool.query(
            "UPDATE orders SET status=$2, progress=$3, updated_at=NOW() WHERE id=$1",
            [event.orderId, statusMap[event.eventType], progress]
          );
        }

        broadcast(event);

        try {
          await fetch(process.env.WEBHOOK_TARGET_URL || "http://webhook-receiver:4000/webhooks/order-events", {
            method: "POST",
            headers: { "Content-Type": "application/json" },
            body: JSON.stringify(event),
          });
        } catch {}

        processed.labels(serviceName, workerName, event.eventType || "unknown").inc();
      } catch (err) {
        failed.labels(serviceName, workerName, "timeline_consume").inc();
      } finally {
        end();
      }
    },
  });

  app.listen(3000, () => console.log("order-api listening on 3000"));
}

start().catch((err) => {
  console.error(err);
  process.exit(1);
});
