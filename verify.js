const fs = require("fs");
const path = require("path");
const crypto = require("crypto");

const LEDGER_FILE = path.join(__dirname, "blockchain-ledger.json");

function sha256(data) {
  return crypto.createHash("sha256").update(JSON.stringify(data)).digest("hex");
}

if (!fs.existsSync(LEDGER_FILE)) {
  console.error("Ledger not found. Run `npm run subscriber` first.");
  process.exit(1);
}

const chain = JSON.parse(fs.readFileSync(LEDGER_FILE, "utf8"));
let valid = true;

for (let i = 0; i < chain.length; i++) {
  const block = chain[i];
  const content = {
    index: block.index,
    timestamp: block.timestamp,
    data: block.data,
    previousHash: block.previousHash
  };
  const expectedHash = sha256(content);

  if (block.hash !== expectedHash) {
    console.error(`Block ${i}: hash does not match.`);
    valid = false;
  }

  if (i === 0 && block.previousHash !== "0") {
    console.error("Genesis block previousHash is invalid.");
    valid = false;
  }

  if (i > 0 && block.previousHash !== chain[i - 1].hash) {
    console.error(`Block ${i}: previousHash does not match block ${i - 1}.`);
    valid = false;
  }
}

if (valid) {
  console.log(`Blockchain valid. Verified ${chain.length} block(s).`);
} else {
  console.log(" Blockchain verification failed. The ledger may have been modified.");
  process.exitCode = 1;
}
