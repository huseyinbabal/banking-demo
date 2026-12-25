// Müşteri gibi davranır: istek cevapsız kalırsa aynı anahtarla yineler, sonra sonucu sorar.
import http from 'k6/http';
import exec from 'k6/execution';
import { check, sleep } from 'k6';
import { Counter, Trend } from 'k6/metrics';

const TRANSFER = 'http://apisix-gateway.apisix';
const SIMULATOR = 'http://fast-gateway:8382/simulator/behaviors';
const SENDER = 'TR760006200000000000001002';
const JSON_BODY = { 'Content-Type': 'application/json' };

// AC-37'deki karışım. Alıcılar yalnızca bu test içindir; ayarları her koşunun başında yenilenir.
const KINDS = [
  { receiver: 'TR200006400000000000003001', behavior: { mode: 'ACCEPT' } },
  { receiver: 'TR900006400000000000003002', behavior: { mode: 'REJECT' } },
  { receiver: 'TR630006400000000000003003', behavior: { mode: 'ACCEPT_NO_RESPONSE' } },
  { receiver: 'TR360006400000000000003004', behavior: { mode: 'DROP_NO_RESPONSE', times: 5 } },
  { receiver: 'TR090006400000000000003005', behavior: { mode: 'UNAVAILABLE' } },
  { receiver: 'TR200006400000000000003001', amount: '200000.00' }, // bakiye yetmez
];

const DURATION = Number(__ENV.DURATION_SECONDS);
const TRANSFERS = 100;
const STOCK_ORDERS = 20;
const TOTAL = TRANSFERS + STOCK_ORDERS;

// Grafana'daki "k6 yük testi" panosu için (SPEC 22.3.12).
const results = new Counter('results');
const settled = new Trend('settled_duration', true);

export const options = {
  scenarios: {
    customers: {
      executor: 'constant-arrival-rate',
      rate: TOTAL,
      timeUnit: `${DURATION}s`,
      duration: `${DURATION}s`,
      preAllocatedVUs: TOTAL,
      gracefulStop: '240s',
    },
  },
  thresholds: { checks: ['rate==1'] },
};

export function setup() {
  for (const { receiver, behavior } of KINDS.filter((kind) => kind.behavior)) {
    const response = http.put(`${SIMULATOR}/${receiver}`, JSON.stringify(behavior), {
      headers: JSON_BODY,
      // Ad verilmezse k6 adresi, yani IBAN'ı, ölçüm etiketine yazar.
      tags: { name: 'simulator' },
    });
    if (response.status >= 300) exec.test.abort(`simülatör ayarlanamadı: ${response.status}`);
  }
}

export default function () {
  const number = exec.scenario.iterationInTest;
  // Zamanlayıcı sınırda bir istek fazla başlatabilir; denetim tam sayı bekler.
  if (number >= TOTAL) return;
  const isStockOrder = number % 6 === 5;
  const kind = KINDS[(number - Math.floor(number / 6)) % KINDS.length];
  const [path, id, body] = isStockOrder
    ? ['stock-orders', 'orderId', { symbol: 'THYAO', quantity: 1, price: '1.00' }]
    : ['transfers', 'transferId', { receiverIban: kind.receiver, amount: kind.amount || '1.00' }];

  const begin = Date.now();
  const created = untilAnswered(() =>
    http.post(`${TRANSFER}/${path}`, JSON.stringify({ senderIban: SENDER, ...body }), {
      headers: { ...JSON_BODY, 'Idempotency-Key': `${__ENV.RUN}-${number}` },
      timeout: '5s',
      tags: { name: path },
    }),
  );
  if (!check(created, { 'istek kabul edildi': (r) => r.status === 200 || r.status === 202 })) return;

  const url = `${TRANSFER}/${path}/${created.json(id)}`;
  let status = 'PENDING';
  for (let i = 0; i < 180 && status === 'PENDING'; i++) {
    sleep(1);
    const answer = http.get(url, { timeout: '5s', tags: { name: path } });
    if (answer.status === 200) status = answer.json('status');
  }
  results.add(1, { kind: path, status });
  if (status !== 'PENDING') settled.add(Date.now() - begin, { kind: path });
  check(status, { 'işlem sonuçlandı': (s) => s !== 'PENDING' });
}

function untilAnswered(send) {
  let response = send();
  const again = ({ status }) => status === 0 || status === 429 || status >= 500;
  for (let i = 0; i < 60 && again(response); i++) {
    sleep(1);
    response = send();
  }
  return response;
}
