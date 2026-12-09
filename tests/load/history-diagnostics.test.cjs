// Run with: node --test tests/load/history-diagnostics.test.cjs (requires k6 in PATH).
const assert = require('node:assert/strict');
const { spawn } = require('node:child_process');
const fs = require('node:fs');
const http = require('node:http');
const os = require('node:os');
const path = require('node:path');
const test = require('node:test');

async function exercise({ diagnostic, status = 201, slowMs = 0 }) {
  const records = [];
  const server = http.createServer((request, response) => {
    if (request.method === 'POST') {
      records.push({ traceparent: request.headers.traceparent, key: request.headers['idempotency-key'] });
      request.resume();
      if (status === 0) return; // The request hangs until k6's real 10-second timeout.
      response.writeHead(status, { 'Content-Type': 'application/json' });
      response.end(status === 201 ? '{"id":"00000000-0000-0000-0000-000000000001"}' : '{"error":"test"}');
    } else {
      response.writeHead(200, { 'Content-Type': 'application/json' });
      response.end('{"items":[],"nextCursor":null}');
    }
  });
  await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve));
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'history-diag-'));
  try {
    const output = path.join(dir, 'console.log');
    const args = ['run', '--console-output', output,
      '-e', `BASE_URL=http://127.0.0.1:${server.address().port}`,
      '-e', 'SOURCE=postgres', '-e', 'MERCHANT=42', '-e', 'DEEP_CURSOR=test',
      '-e', 'RUN_ID=mock', '-e', 'RATE=1', '-e', 'WRITE_RATE=1', '-e', 'DURATION=1s',
      '-e', `TRACE_DIAGNOSTICS=${diagnostic ? '1' : '0'}`, '-e', `DIAG_SLOW_MS=${slowMs}`,
      'load/history-comparison.js'];
    const child = spawn('k6', args, { stdio: ['ignore', 'ignore', 'pipe'] });
    let errors = '';
    child.stderr.on('data', (chunk) => { errors += chunk; });
    const code = await new Promise((resolve, reject) => { child.on('error', reject); child.on('exit', resolve); });
    return { code, errors, records, log: fs.existsSync(output) ? fs.readFileSync(output, 'utf8') : '' };
  } finally {
    await new Promise((resolve) => server.close(resolve));
    fs.rmSync(path.join(dir, 'console.log'), { force: true });
    fs.rmdirSync(dir);
  }
}

test('ordinary runs do not inject trace context or emit diagnostic records', async () => {
  const { code, errors, records, log } = await exercise({ diagnostic: false });
  assert.equal(code, 0, errors);
  assert.ok(records.length > 0);
  assert.ok(records.every((r) => !r.traceparent && r.key));
  assert.doesNotMatch(log, /POST_DIAG/);
});

test('diagnostics correlate POST, sampled trace and returned payment', async () => {
  const { code, errors, records, log } = await exercise({ diagnostic: true });
  assert.equal(code, 0, errors);
  assert.ok(records.length > 0);
  for (const { traceparent, key } of records) {
    assert.match(traceparent, /^00-(?!0{32})[0-9a-f]{32}-(?!0{16})[0-9a-f]{16}-01$/);
    assert.ok(log.includes(traceparent.split('-')[1]));
    assert.ok(log.includes(key));
  }
  assert.match(log, /00000000-0000-0000-0000-000000000001/);
});

test('diagnostics record a failed response without inventing a payment id', async () => {
  const { code, records, log } = await exercise({ diagnostic: true, status: 503 });
  assert.equal(code, 99); // k6 detects the failed HTTP check.
  assert.ok(records.length > 0);
  assert.match(log, /POST_DIAG/);
  assert.match(log, /paymentId.{1,6}null/);
  assert.ok(records.every((r) => log.includes(r.traceparent.split('-')[1])));
});

test('fast successful diagnostics are sampled but do not exceed the slow threshold', async () => {
  const { code, errors, records, log } = await exercise({ diagnostic: true, slowMs: 60000 });
  assert.equal(code, 0, errors);
  assert.ok(records.length > 0 && records.every((r) => r.traceparent));
  assert.doesNotMatch(log, /POST_DIAG/);
});

test('a client timeout keeps the trace and idempotency key without an invented payment id', async () => {
  const { code, records, log } = await exercise({ diagnostic: true, status: 0 });
  assert.equal(code, 99);
  assert.ok(records.length > 0);
  assert.match(log, /POST_DIAG/);
  assert.match(log, /paymentId.{1,6}null/);
  assert.ok(records.every((r) => log.includes(r.traceparent.split('-')[1]) && log.includes(r.key)));
});
