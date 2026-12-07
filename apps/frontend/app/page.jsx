"use client";

import { useEffect, useMemo, useState } from "react";

const API = process.env.NEXT_PUBLIC_API_URL || "http://localhost:3000";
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
  "notification.failed.v1": 100,
};

export default function HomePage() {
  const [orders, setOrders] = useState([]);
  const [timeline, setTimeline] = useState([]);
  const [webhooks, setWebhooks] = useState([]);
  const [loading, setLoading] = useState(false);

  async function loadOrders() {
    const res = await fetch(`${API}/orders`);
    setOrders(await res.json());
  }

  async function loadWebhooks() {
    const res = await fetch(`${API}/webhooks`);
    setWebhooks(await res.json());
  }

  useEffect(() => {
    loadOrders().catch(console.error);
    loadWebhooks().catch(console.error);

    const eventSource = new EventSource(`${API}/events/stream`);
    eventSource.onmessage = (event) => {
      const update = JSON.parse(event.data);
      setTimeline((prev) => [update, ...prev].slice(0, 100));
      setWebhooks((prev) => [update, ...prev].slice(0, 100));
      loadOrders().catch(console.error);
    };
    return () => eventSource.close();
  }, []);

  async function createOrder(failStock = false, failPayment = false) {
    setLoading(true);
    try {
      await fetch(`${API}/orders`, {
        method: "POST",
        headers: {"Content-Type":"application/json"},
        body: JSON.stringify({
          customerId: "customer-1",
          items: [{ sku: "SKU-1", qty: 1 }],
          failStock,
          failPayment,
        }),
      });
    } finally {
      setLoading(false);
    }
  }

  const groupedTimeline = useMemo(() => {
    const map = {};
    for (const event of timeline) {
      if (!map[event.orderId]) map[event.orderId] = [];
      map[event.orderId].push(event);
    }
    return map;
  }, [timeline]);

  const cardStyle = { background: "#111827", borderRadius: 16, padding: 16, boxShadow: "0 8px 24px rgba(0,0,0,0.25)" };
  const buttonStyle = { background: "#2563eb", color: "white", border: "none", borderRadius: 10, padding: "10px 14px", cursor: "pointer", marginRight: 10, marginBottom: 10 };

  return (
    <main style={{ maxWidth: 1400, margin: "0 auto", padding: 24 }}>
      <h1 style={{ fontSize: 32, marginBottom: 12 }}>Kafka Enterprise v3 - Workers + Metrics</h1>
      <p style={{ lineHeight: 1.6, color: "#cbd5e1" }}>
        Versión con worker_name visible, tracking por pedido, retry visible y dashboard de Grafana por worker.
      </p>

      <section style={{ ...cardStyle, marginTop: 24 }}>
        <h2 style={{ marginTop: 0 }}>Crear pedido</h2>
        <button style={buttonStyle} disabled={loading} onClick={() => createOrder(false, false)}>Crear pedido OK</button>
        <button style={buttonStyle} disabled={loading} onClick={() => createOrder(true, false)}>Crear pedido FAIL STOCK</button>
        <button style={buttonStyle} disabled={loading} onClick={() => createOrder(false, true)}>Crear pedido FAIL PAYMENT</button>
      </section>

      <section style={{ ...cardStyle, marginTop: 24 }}>
        <h2 style={{ marginTop: 0 }}>Órdenes</h2>
        <div style={{ display: "grid", gap: 12 }}>
          {orders.map((order) => (
            <article key={order.id} style={{ background: "#1f2937", borderRadius: 12, padding: 12 }}>
              <div><strong>Order:</strong> {order.id}</div>
              <div><strong>Status:</strong> {order.status}</div>
              <div><strong>Progress:</strong> {order.progress}%</div>
              <div><strong>Customer:</strong> {order.customer_id}</div>
            </article>
          ))}
        </div>
      </section>

      <section style={{ ...cardStyle, marginTop: 24 }}>
        <h2 style={{ marginTop: 0 }}>Timeline SSE</h2>
        <div style={{ display: "grid", gap: 12 }}>
          {timeline.map((event, i) => (
            <article key={i} style={{ background: "#1f2937", borderRadius: 12, padding: 12 }}>
              <div><strong>Event:</strong> {event.eventType}</div>
              <div><strong>Order:</strong> {event.orderId}</div>
              <div><strong>Source:</strong> {event.source}</div>
              <div><strong>Worker:</strong> {event.worker || "-"}</div>
              <div><strong>Progress:</strong> {progressMap[event.eventType] || 0}%</div>
              <div><strong>Created:</strong> {event.createdAt}</div>
            </article>
          ))}
        </div>
      </section>

      <section style={{ ...cardStyle, marginTop: 24 }}>
        <h2 style={{ marginTop: 0 }}>Tracking por pedido</h2>
        <div style={{ display: "grid", gap: 12 }}>
          {Object.entries(groupedTimeline).map(([orderId, events]) => (
            <article key={orderId} style={{ background: "#1f2937", borderRadius: 12, padding: 12 }}>
              <div><strong>Order:</strong> {orderId}</div>
              <div style={{ marginTop: 8 }}>
                {events.slice().sort((a, b) => new Date(a.createdAt) - new Date(b.createdAt)).map((event, i) => (
                  <div key={i} style={{ padding: "4px 0" }}>
                    - {event.eventType} ({event.source} / {event.worker || "-"}) → {progressMap[event.eventType] || 0}%
                  </div>
                ))}
              </div>
            </article>
          ))}
        </div>
      </section>

      <section style={{ ...cardStyle, marginTop: 24 }}>
        <h2 style={{ marginTop: 0 }}>Webhooks recibidos</h2>
        <div style={{ display: "grid", gap: 12 }}>
          {webhooks.map((event, i) => (
            <article key={i} style={{ background: "#1f2937", borderRadius: 12, padding: 12 }}>
              <div><strong>Event:</strong> {event.eventType}</div>
              <div><strong>Order:</strong> {event.orderId}</div>
              <div><strong>Source:</strong> {event.source}</div>
              <div><strong>Worker:</strong> {event.worker || "-"}</div>
            </article>
          ))}
        </div>
      </section>
    </main>
  );
}
