const express = require("express");
const cors = require("cors");

const app = express();
app.use(cors({ origin: "http://localhost:3001" }));
app.use(express.json());

const received = [];

app.post("/webhooks/order-events", (req, res) => {
  received.unshift(req.body);
  if (received.length > 200) received.pop();
  res.json({ ok: true });
});

app.get("/received", (_req, res) => {
  res.json(received);
});

app.listen(4000, () => console.log("webhook-receiver listening on 4000"));
