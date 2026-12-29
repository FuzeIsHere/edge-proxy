const http = require('http');

const PORT = 9090;
const LATENCY_MS = 200; // Simulates real DB/network latency
let originHits = 0;

const server = http.createServer((req, res) => {
  if (req.url === '/__reset') {
    originHits = 0;
    res.writeHead(200, { 'Content-Type': 'text/plain' });
    return res.end('Origin hit count reset to 0\n');
  }

  originHits++;
  const currentHit = originHits;
  console.log(`[ORIGIN] Hit #${currentHit} -> ${req.method} ${req.url}`);

  // Simulate slow origin response so cache hits & coalescing stand out
  setTimeout(() => {
    res.writeHead(200, {
      'Content-Type': 'application/json',
      'Cache-Control': 'public, max-age=300',
    });
    res.end(JSON.stringify({
      message: 'Hello from Origin!',
      path: req.url,
      originHitNumber: currentHit,
      servedAt: new Date().toISOString(),
    }));
  }, LATENCY_MS);
});

server.listen(PORT, () => {
  console.log(`Mock Origin listening on http://localhost:${PORT} (artificial latency: ${LATENCY_MS}ms)`);
});