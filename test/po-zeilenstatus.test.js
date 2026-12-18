// Regressionstest: Bestellzeilen-Upload zählt empfangene Zeilen nicht als Zulauf
// (eng begrenzte Korrektur, Freigabe David 18.12.2026).
//
// Fehlerbild: Der MRPeasy-Export der Bestellzeilen (Bestellungen → Zeilen,
// list-csv?pur_ord_type=20) hat zwei Spalten "Status": die erste ist der
// Bestellstatus (Neue Bestellung/Bestellt/Verschickt/Empfangen …), die letzte
// der Zeilenstatus (Angefordert/Geplant/Empfangen). /api/upload-purchase-orders
// filterte nur nach dem Bestellstatus. Bei teilempfangenen Bestellungen
// (z. B. PO00238, PO00224) zählten die bereits empfangenen Zeilen dadurch
// zusätzlich als erwarteter Zulauf.
//
// Der Test startet server.js unverändert als eigenen Prozess mit leerem
// Temp-DATA_DIR (kein Zugriff auf echte Daten), lädt einen kleinen Export
// hoch und prüft die geschriebene purchase-orders.json.
//
// Aufruf: node test/po-zeilenstatus.test.js

const fs = require('fs');
const os = require('os');
const path = require('path');
const net = require('net');
const crypto = require('crypto');
const { spawn } = require('child_process');

let failed = 0;
function assertEqual(actual, expected, label) {
  const ok = JSON.stringify(actual) === JSON.stringify(expected);
  console.log(`${ok ? 'OK  ' : 'FAIL'} ${label}` + (ok ? '' : ` — erwartet ${JSON.stringify(expected)}, erhalten ${JSON.stringify(actual)}`));
  if (!ok) failed++;
}

const freierPort = () => new Promise((res, rej) => {
  const s = net.createServer();
  s.listen(0, '127.0.0.1', () => { const p = s.address().port; s.close(() => res(p)); });
  s.on('error', rej);
});

const HEADER = ['Nummer', 'Status', 'Lieferant', 'Artikelnr.', 'Artikelbezeichnung', 'Menge', 'Erw. Lieferdatum', 'Gesamt', 'Steuer', 'Status'];
const zeile = (nr, poStatus, sku, menge, zeilenStatus) =>
  [nr, poStatus, 'ACT', sku, sku + ' Test', menge, '01.01.2099', '0', '0', zeilenStatus];

async function hochladen(base, auth, rows) {
  const csv = '﻿' + rows.map(r => r.map(f => `"${f}"`).join(';')).join('\n') + '\n';
  const fd = new FormData();
  fd.append('file', new Blob([csv], { type: 'text/csv' }), 'bestellzeilen.csv');
  const r = await fetch(base + '/api/upload-purchase-orders', { method: 'POST', body: fd, headers: { Authorization: auth } });
  return { status: r.status, body: await r.json() };
}

(async () => {
  const dataDir = fs.mkdtempSync(path.join(os.tmpdir(), 'fc-po-test-'));
  const port = await freierPort();
  const pw = crypto.randomBytes(12).toString('hex');
  const env = { ...process.env, DATA_DIR: dataDir, PORT: String(port), APP_USERNAME: 'test', APP_PASSWORD: pw, NODE_ENV: 'development' };
  const srv = spawn(process.execPath, ['server.js'], { cwd: path.join(__dirname, '..'), env, stdio: ['ignore', 'pipe', 'pipe'] });
  let log = '';
  srv.stdout.on('data', d => { log += d; });
  srv.stderr.on('data', d => { log += d; });
  const base = `http://127.0.0.1:${port}`;
  const auth = 'Basic ' + Buffer.from('test:' + pw).toString('base64');

  try {
    for (let i = 0; i < 100; i++) {
      try { const r = await fetch(base + '/', { headers: { Authorization: auth } }); if (r.status) break; } catch { /* startet noch */ }
      await new Promise(r => setTimeout(r, 100));
    }

    // 1) Teilempfangene Bestellung + Neue Bestellung + abgeschlossene Bestellung
    const r1 = await hochladen(base, auth, [
      HEADER,
      zeile('PO00238', 'Bestellt',        'ZITRO-FP-9', '20', 'Empfangen'),   // schon im Lager
      zeile('PO00238', 'Bestellt',        'ZITRO-FP-9', '10', 'Geplant'),     // noch offen
      zeile('PO00224', 'Bestellt',        'GLYC-FP-9',  '120', 'Geplant'),
      zeile('PO00224', 'Bestellt',        'GLYC-FP-9',  '30', 'Empfangen'),
      zeile('PO00260', 'Neue Bestellung', 'FRUKT-PL-9', '5', 'Angefordert'),
      zeile('PO00200', 'Empfangen',       'FRUKT-PL-9', '99', 'Empfangen'),   // ganz empfangen
    ]);
    assertEqual(r1.status, 200, 'Upload angenommen');
    const inc = JSON.parse(fs.readFileSync(path.join(dataDir, 'purchase-orders.json'), 'utf8')).incoming;
    assertEqual(inc['ZITRO-FP-9'] && inc['ZITRO-FP-9'].totalKg, 10, 'Teilempfangen: nur offene Zeile (10) zählt, empfangene 20 nicht');
    assertEqual(inc['GLYC-FP-9'] && inc['GLYC-FP-9'].totalKg, 120, 'Teilempfangen: empfangene Zeile (30) zählt nicht');
    assertEqual(inc['FRUKT-PL-9'] && inc['FRUKT-PL-9'].totalKg, 5, 'Neue Bestellung zählt, ganz empfangene Bestellung nicht');
    assertEqual(inc['ZITRO-FP-9'].orders.map(o => o.poNr), ['PO00238'], 'Bestellnummer bleibt erhalten');

    // 2) Export mit nur einer Status-Spalte: Verhalten unverändert (Bestellstatus)
    const r2 = await hochladen(base, auth, [
      HEADER.slice(0, 9),
      zeile('PO00238', 'Bestellt', 'ZITRO-FP-9', '10', '').slice(0, 9),
      zeile('PO00200', 'Empfangen', 'FRUKT-PL-9', '99', '').slice(0, 9),
    ]);
    assertEqual(r2.status, 200, 'Upload mit einer Status-Spalte angenommen');
    const inc2 = JSON.parse(fs.readFileSync(path.join(dataDir, 'purchase-orders.json'), 'utf8')).incoming;
    assertEqual(Object.keys(inc2), ['ZITRO-FP-9'], 'Eine Status-Spalte: Filter nach Bestellstatus wie bisher');
  } catch (e) {
    console.log('FAIL Ausnahme: ' + e.message + '\n' + log.slice(-2000));
    failed++;
  } finally {
    const beendet = new Promise(r => srv.once('exit', r));
    srv.kill();
    await beendet;
    fs.rmSync(dataDir, { recursive: true, force: true });
  }
  console.log(failed ? `\n${failed} Test(s) fehlgeschlagen` : '\nAlle Tests bestanden');
  // kein process.exit(): unter Windows bricht das mit offenen fetch-Sockets per libuv-Assertion ab
  process.exitCode = failed ? 1 : 0;
})();
