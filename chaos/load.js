// Submits payments with an Idempotency-Key and retries with the same key until the API gives a
// final answer, so a crash between "stored" and "responded" can never create a second payment.
// Logs one line per outcome; the chaos script checks every one against the database and the bank.
import http from 'k6/http';
import { sleep } from 'k6';

const TARGET = __ENV.TARGET || 'http://gateway:8080';
// Mostly good cards, some that the bank declines, some whose capture it refuses after authorizing.
const CARDS = [['tok_visa', 0.85], ['tok_declined', 0.10], ['tok_capture_fails', 0.05]];

export const options = {
  vus: parseInt(__ENV.VUS || '20', 10),
  duration: __ENV.DURATION || '90s',
  gracefulStop: '100s',
};

const uuid = () => 'xxxxxxxx-xxxx-4xxx-8xxx-xxxxxxxxxxxx'.replace(/x/g, () => Math.floor(Math.random() * 16).toString(16));

function card() {
  let roll = Math.random();
  for (const [token, share] of CARDS) {
    if ((roll -= share) < 0) return token;
  }
  return CARDS[0][0];
}

export default function () {
  const key = uuid();
  const cardToken = card();
  const body = JSON.stringify({ amount: (100 + Math.floor(Math.random() * 50000)) / 100, currency: 'TRY', cardToken });
  const params = { timeout: '5s', headers: { 'Content-Type': 'application/json', 'X-Api-Key': 'demo-key-acme', 'Idempotency-Key': key } };

  const deadline = Date.now() + 90000;
  for (let attempt = 0; Date.now() < deadline; attempt++) {
    const res = http.post(`${TARGET}/payments`, body, params);
    if (res.status === 202 || res.status === 200) {
      console.log(`ACK ${key} ${res.json('id')} ${cardToken}`);
      sleep(0.3); // about 60 payments a second in total: the workers keep up, so the faults hit work in progress
      return;
    }
    if (res.status >= 400 && res.status < 500) return console.log(`UNEXPECTED ${key} ${res.status}`);
    sleep(Math.min(0.1 * 2 ** attempt, 2)); // connection refused, 502 from the gateway, 500 while the database is down
  }
  console.log(`GAVEUP ${key}`);
}
