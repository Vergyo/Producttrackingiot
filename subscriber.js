const mqtt = require("mqtt");
const crypto = require("crypto");
const fs = require("fs");
const path = require("path");

const BROKER_URL = "mqtt://broker.hivemq.com";
const TOPIC = "binus/product-tracking/demo-2026/data";
const LEDGER_FILE = path.join(__dirname, "blockchain-ledger.json");

function sha256(data) {
  return crypto.createHash("sha256").update(JSON.stringify(data)).digest("hex");
}

function createBlock(index, timestamp, data, previousHash) {
  const blockContent = { index, timestamp, data, previousHash };
  return {
    ...blockContent,
    hash: sha256(blockContent)
  };
}

function loadLedger() {
  try {
    if (fs.existsSync(LEDGER_FILE)) {
      const saved = JSON.parse(fs.readFileSync(LEDGER_FILE, "utf8"));
      if (Array.isArray(saved) && saved.length > 0) return saved;
    }
  } catch (err) {
    console.error("Could not read ledger:", err.message);
  }

  const genesis = createBlock(
    0,
    new Date().toISOString(),
    { type: "GENESIS", message: "Product Tracking blockchain ledger started" },
    "0"
  );
  fs.writeFileSync(LEDGER_FILE, JSON.stringify([genesis], null, 2));
  return [genesis];
}

let blockchain = loadLedger();

function addTrackingBlock(productData) {
  const previousBlock = blockchain[blockchain.length - 1];

  const block = createBlock(
    blockchain.length,
    new Date().toISOString(),
    {
      type: "PRODUCT_TRACKING_UPDATE",
      productId: productData.productId,
      productName: productData.productName,
      location: productData.location,
      status: productData.status,
      temperatureC: productData.temperatureC,
      deviceId: productData.deviceId,
      eventTimestamp: productData.timestamp
    },
    previousBlock.hash
  );

  blockchain.push(block);
  fs.writeFileSync(LEDGER_FILE, JSON.stringify(blockchain, null, 2));

  console.log("\\nNew blockchain block saved");
  console.log("   Block index :", block.index);
  console.log("   Product ID  :", productData.productId);
  console.log("   Location    :", productData.location);
  console.log("   Status      :", productData.status);
  console.log("   Temperature :", productData.temperatureC, "°C");
  console.log("   Previous hash:", block.previousHash);
  console.log("   Block hash  :", block.hash);
}

const client = mqtt.connect(BROKER_URL, {
  connectTimeout: 10000,
  reconnectPeriod: 2000
});

client.on("connect", () => {
  console.log("Product tracking subscriber connected:", BROKER_URL);

  client.subscribe(TOPIC, { qos: 1 }, (err) => {
    if (err) {
      console.error(" Subscribe error:", err.message);
    } else {
      console.log("Listening on topic:", TOPIC);
      console.log("Blockchain ledger:", LEDGER_FILE);
    }
  });
});

client.on("message", (topic, message) => {
  try {
    const productData = JSON.parse(message.toString());

    if (!productData.productId || !productData.location || !productData.status) {
      console.error("Ignored message: required product fields are missing.");
      return;
    }

    console.log("\\n Received MQTT message:", message.toString());
    addTrackingBlock(productData);
  } catch (err) {
    console.error(" Could not process message:", err.message);
  }
});

client.on("reconnect", () => console.log(" Reconnecting..."));
client.on("error", (err) => console.error(" MQTT error:", err.message));
client.on("close", () => console.log(" Connection closed"));

process.on("SIGINT", () => {
  console.log("\\nStopping product tracking subscriber...");
  client.end(false, () => process.exit(0));
});
