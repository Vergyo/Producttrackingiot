const mqtt = require("mqtt");

const BROKER_URL = "mqtt://broker.hivemq.com";

const TOPIC = "binus/product-tracking/demo-2026/data";

const PRODUCT = {
  productId: "PRD-1001",
  productName: "Fresh Milk 1L",
  supplier: "FreshFarm Dairy",
  origin: "Bandung"
};

const checkpoints = [
  { location: "Factory Warehouse, Bandung", status: "Registered", temperature: 4.0 },
  { location: "Distribution Center, Bandung", status: "In Transit", temperature: 4.4 },
  { location: "Regional Warehouse, Jakarta", status: "At Warehouse", temperature: 5.1 },
  { location: "Delivery Vehicle, Jakarta", status: "In Transit", temperature: 4.8 },
  { location: "Customer Destination, Jakarta", status: "Delivered", temperature: 4.5 }
];

let checkpointIndex = 0;

const client = mqtt.connect(BROKER_URL, {
  connectTimeout: 10000,
  reconnectPeriod: 2000
});

client.on("connect", () => {
  console.log(" Product sensor connected to MQTT broker:", BROKER_URL);
  console.log(" Publishing to topic:", TOPIC);
  console.log("ℹ Data is simulated; no physical sensor is connected.");

  setInterval(() => {
    const checkpoint = checkpoints[checkpointIndex];

    const payload = {
      ...PRODUCT,
      deviceId: "product-sensor-001",
      location: checkpoint.location,
      status: checkpoint.status,
      temperatureC: Number((checkpoint.temperature + (Math.random() * 0.6 - 0.3)).toFixed(1)),
      timestamp: new Date().toISOString()
    };

    const message = JSON.stringify(payload);

    client.publish(TOPIC, message, { qos: 1 }, (err) => {
      if (err) {
        console.error(" Publish error:", err.message);
      } else {
        console.log(" Published product tracking data:", message);
      }
    });

    checkpointIndex = (checkpointIndex + 1) % checkpoints.length;
  }, 5000);
});

client.on("reconnect", () => console.log(" Reconnecting to MQTT broker..."));
client.on("error", (err) => console.error(" MQTT error:", err.message));
client.on("close", () => console.log("Connection closed"));

process.on("SIGINT", () => {
  console.log("\\nStopping simulated product sensor...");
  client.end(false, () => process.exit(0));
});
