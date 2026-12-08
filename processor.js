
const mqtt = require("mqtt");
const crypto = require("crypto");
const fs = require("fs");
const path = require("path");

const BROKER_URL = "mqtt://broker.hivemq.com";

const RAW_TOPIC = "binus/product-tracking/demo-2026/data";
const PROCESSED_TOPIC = "binus/product-tracking/demo-2026/processed";

const LEDGER_FILE = path.join(__dirname, "ledger.json");

const client = mqtt.connect(BROKER_URL, {
  connectTimeout: 10000,
  reconnectPeriod: 2000,
});

// Create ledger if not exists
if (!fs.existsSync(LEDGER_FILE)) {
  fs.writeFileSync(LEDGER_FILE, JSON.stringify([], null, 2));
}

// Read existing ledger
function readLedger() {
  try {
    const data = JSON.parse(fs.readFileSync(LEDGER_FILE, "utf8"));
    return Array.isArray(data) ? data : [];
  } catch (error) {
    console.error("Ledger read error:", error.message);
    return [];
  }
}

// SHA-256 HASH FUNCTION
function calculateHash(data) {
  return crypto
    .createHash("sha256")
    .update(JSON.stringify(data))
    .digest("hex");
}

// Validate product tracking data
function isValidPayload(data) {
  return (
    data &&
    typeof data.productId === "string" &&
    typeof data.productName === "string" &&
    typeof data.supplier === "string" &&
    typeof data.origin === "string" &&
    typeof data.deviceId === "string" &&
    typeof data.location === "string" &&
    typeof data.status === "string" &&
    Number.isFinite(data.temperatureC) &&
    typeof data.timestamp === "string"
  );
}

// Process product tracking data
function recordCheckpoint(payload) {
  if (!isValidPayload(payload)) {
    console.log("Invalid sensor data received!");
    console.log("Received payload:", payload);
    return;
  }

  const ledger = readLedger();

  // Find the last record for THIS product only
  const productRecords = ledger.filter(
    (record) => record.productId === payload.productId
  );

  const previousRecord = productRecords.length
    ? productRecords[productRecords.length - 1]
    : null;

  const previousHash = previousRecord
    ? previousRecord.hash
    : "GENESIS";

  // Create checkpoint record
  const record = {
    index: productRecords.length + 1,
    productId: payload.productId,
    productName: payload.productName,
    supplier: payload.supplier,
    origin: payload.origin,
    deviceId: payload.deviceId,
    location: payload.location,
    status: payload.status,
    temperatureC: payload.temperatureC,
    timestamp: payload.timestamp,
    previousHash: previousHash,
  };

  // Generate SHA-256 hash
  record.hash = calculateHash(record);

  // Store record in ledger
  ledger.push(record);

  fs.writeFileSync(
    LEDGER_FILE,
    JSON.stringify(ledger, null, 2)
  );

  // Publish hashed record
  client.publish(
    PROCESSED_TOPIC,
    JSON.stringify(record),
    { qos: 1 },
    (error) => {
      if (error) {
        console.error("Publish error:", error.message);
      } else {
        // Display tracking information
        console.log("\n========== PRODUCT TRACKING ==========");
        console.log("Product ID   :", record.productId);
        console.log("Product Name :", record.productName);
        console.log("Supplier     :", record.supplier);
        console.log("Origin       :", record.origin);
        console.log("Location     :", record.location);
        console.log("Status       :", record.status);
        console.log("Temperature  :", record.temperatureC, "°C");
        console.log("Device ID   :", record.deviceId);
        console.log("Timestamp   :", record.timestamp);

        console.log("------------------------------------");
        console.log("Previous Hash:");
        console.log(record.previousHash);

        console.log("------------------------------------");
        console.log("SHA-256 HASH:");
        console.log(record.hash);
        console.log("====================================\n");
      }
    }
  );
}

// Connect to MQTT broker
client.on("connect", () => {
  console.log("Processor connected to MQTT broker");
  console.log("Waiting for sensor data...");

  client.subscribe(RAW_TOPIC, { qos: 1 }, (error) => {
    if (error) {
      console.error("Subscribe error:", error.message);
    } else {
      console.log("Topic:", RAW_TOPIC);
    }
  });
});

// Receive sensor messages
let processingQueue = Promise.resolve();

client.on("message", (topic, message) => {
  try {
    const rawData = message.toString();
    const payload = JSON.parse(rawData);

    console.log("\nSensor data received:");
    console.log(payload);

    processingQueue = processingQueue
      .then(() => recordCheckpoint(payload))
      .catch((error) => {
        console.error("Processing error:", error.message);
      });

  } catch (error) {
    console.error("Invalid JSON message:", error.message);
  }
});

// MQTT error
client.on("error", (error) => {
  console.error("MQTT Error:", error.message);
});

// Stop processor with CTRL + C
process.on("SIGINT", () => {
  console.log("\nStopping processor...");
  client.end(false, {}, () => {
    process.exit(0);
  });
});
