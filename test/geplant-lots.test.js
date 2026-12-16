// Regressionstest: Chargenstatus-Bereinigung (David-Vorgabe 16.12.2026,
// inkl. zweiter Rückmeldung zu fehlendem/unbekanntem Status).
//
// Fehlerbild (erster produktiver Wochenlauf): MRPeasy führt Chargen, die
// noch nicht physisch eingegangen/produziert sind (Status "Geplant",
// "Angefordert" etc.), bereits mit Menge in "Auf Lager"/"Verfügbar". Der
// Forecast Importer zählte das fälschlich als echten Bestand und gab dadurch
// Produktion frei, für die keine Rohware da war (Vitamin C, Fruktose,
// Glycin — 6 von 13 Wochen-MOs nicht vollständig materialgedeckt).
//
// Zweite Rückmeldung (selber Tag): ein fehlender/unbekannter Chargenstatus
// (z.B. ein alter Export ohne Status-Spalte) darf nicht stillschweigend als
// physisch verfügbar durchgehen ("fail-open" wurde rückgängig gemacht,
// siehe isLotStatusUnknown) — und abgelaufene/gesperrte Chargen müssen
// nachweislich auch aus der PRODUZIERBAREN Rohwarenmenge (poolKg) raus sein,
// nicht nur aus der allgemeinen Bestandsanzeige.
//
// Dieser Test dupliziert bewusst die reinen, zustandslosen Kernfunktionen
// aus server.js (isLotPlanned/isLotExpired/isLotBlocked/
// computeExpiredStockMaps/excludedStockOf), weil server.js ein
// monolithischer Express-Prozess ohne Modul-Exporte ist. Der erste Test
// ("Statuswerte synchron") liest die tatsächliche UNCONFIRMED_LOT_STATUSES-
// Definition direkt aus server.js und vergleicht sie mit der hier erwarteten
// Liste — ändert sich server.js ohne diese Datei anzupassen, schlägt der
// Test fehl, statt stillschweigend zu veralten.
//
// Aufruf: node test/geplant-lots.test.js

const fs = require('fs');
const path = require('path');

let failed = 0;
function assertEqual(actual, expected, label) {
  const ok = JSON.stringify(actual) === JSON.stringify(expected);
  console.log(`${ok ? 'OK  ' : 'FAIL'} ${label}` + (ok ? '' : ` — erwartet ${JSON.stringify(expected)}, erhalten ${JSON.stringify(actual)}`));
  if (!ok) failed++;
}
function assert(cond, label) {
  console.log(`${cond ? 'OK  ' : 'FAIL'} ${label}`);
  if (!cond) failed++;
}

// ─── Drift-Guard: Statuswerte aus server.js extrahieren ────────────────────
const serverSrc = fs.readFileSync(path.join(__dirname, '..', 'server.js'), 'utf8');
const m = serverSrc.match(/const UNCONFIRMED_LOT_STATUSES = new Set\(\[([\s\S]*?)\]\);/);
assert(!!m, 'UNCONFIRMED_LOT_STATUSES in server.js gefunden');
const actualStatuses = m ? [...m[1].matchAll(/'([^']+)'/g)].map(x => x[1]).sort() : [];
const expectedStatuses = [
  'geplant', 'angefordert', 'abgebrochen',
  'rma wartet auf die qualitätsprüfung', 'rma wartet auf reparatur',
  'rma versandfertig', 'rma zurückgegeben',
].sort();
assertEqual(actualStatuses, expectedStatuses, 'server.js schließt exakt die erwarteten Chargenstatus aus');

// mainAvailOf darf negative Werte nicht auf 0 klemmen (David-Vorgabe,
// bestätigter ungedeckter Kundenauftrag muss sichtbar bleiben) — Drift-Guard
// per Textsuche, da die Funktion als Closure in buildWochenplanungData lebt.
const mainAvailOfMatch = serverSrc.match(/const mainAvailOf\s*=\s*sku\s*=>[^\n]+/);
assert(!!mainAvailOfMatch, 'mainAvailOf-Definition gefunden');
assert(mainAvailOfMatch && !/Math\.max\(0,/.test(mainAvailOfMatch[0]), 'mainAvailOf klemmt NICHT auf 0 (negativer Bedarf bleibt sichtbar)');

// isLotStatusUnknown muss existieren und darf "empfangen" nicht ausschließen
// (David-Vorgabe 16.12.2026, zweite Rückmeldung: fehlender/unbekannter
// Status darf nicht stillschweigend als verfügbar durchgehen — "fail-open"
// wurde bewusst rückgängig gemacht).
assert(/function isLotStatusUnknown\(l\)/.test(serverSrc), 'isLotStatusUnknown in server.js gefunden (kein fail-open mehr)');
assert(/statusColumnMissing/.test(serverSrc), 'statusColumnMissing-Flag beim Chargen-Upload gesetzt');

// ─── Nachgebaute Kernlogik (muss mit server.js synchron gehalten werden) ───
const UNCONFIRMED_LOT_STATUSES = new Set(expectedStatuses);
function isLotPlanned(l) {
  return UNCONFIRMED_LOT_STATUSES.has((l.status || '').trim().toLowerCase());
}
function parseDeDate(s) {
  if (!s) return null;
  const mm = String(s).match(/^(\d{1,2})\.(\d{1,2})\.(\d{4})/);
  return mm ? new Date(+mm[3], +mm[2] - 1, +mm[1]) : null;
}
function isLotExpired(l, today) {
  const exp = parseDeDate(l.verfallsdatum);
  return !!(exp && exp < today);
}
function isLotBlocked(l) {
  const where = ((l.standort || '') + ' ' + (l.lagerort || '')).toLowerCase();
  return where.includes('sperr') || where.includes('quarantän');
}
function isLotStatusUnknown(l) {
  const st = (l.status || '').trim().toLowerCase();
  return st !== 'empfangen' && !UNCONFIRMED_LOT_STATUSES.has(st);
}
function computeExpiredStockMapsFrom(lots, today) {
  const main = {}, blocked = {}, planned = {}, unknown = {};
  for (const [sku, lotArr] of Object.entries(lots)) {
    for (const l of lotArr) {
      if (l.standort === 'Amazon FBA') continue;
      if (isLotPlanned(l)) { planned[sku] = (planned[sku] || 0) + (l.verfuegbar || 0); continue; }
      if (isLotStatusUnknown(l)) { unknown[sku] = (unknown[sku] || 0) + (l.verfuegbar || 0); continue; }
      if (isLotBlocked(l) && !isLotExpired(l, today)) { blocked[sku] = (blocked[sku] || 0) + (l.verfuegbar || 0); continue; }
      if (!isLotExpired(l, today)) continue;
      main[sku] = (main[sku] || 0) + (l.verfuegbar || 0);
    }
  }
  return { main, blocked, planned, unknown };
}
function excludedStockOf(expiredStock, sku) {
  return (expiredStock.main[sku] || 0) + (expiredStock.blocked[sku] || 0)
    + (expiredStock.planned[sku] || 0) + (expiredStock.unknown[sku] || 0);
}

const TODAY = new Date(2026, 11, 16);

// ─── Fall 1: Vitamin C (Original-Fehlermeldung, 16.12.2026) ────────────────
// 22,8 kg echt verfügbar + 500 kg ("Geplant", 20 Stk. à 25 kg) → korrigiert
// exakt auf 22,8 kg, nicht 522,8 kg.
{
  const lots = {
    'A00106': [{ status: 'Empfangen', verfuegbar: 22.8, standort: 'Main site' }],
    'VITAMC-PL-9': [{ status: 'Geplant', verfuegbar: 20, standort: 'Main site' }],
  };
  const es = computeExpiredStockMapsFrom(lots, TODAY);
  const rawKg = 22.8 - excludedStockOf(es, 'A00106');
  const sackKg = 25;
  const pool9Stk = 20 - excludedStockOf(es, 'VITAMC-PL-9');
  const poolKg = rawKg + pool9Stk * sackKg;
  assertEqual(+poolKg.toFixed(1), 22.8, 'Vitamin C: poolKg korrigiert auf 22,8 kg (nicht 522,8 kg)');
}

// ─── Fall 2: Fruktose (Original-Fehlermeldung, 16.12.2026) ─────────────────
// 0 kg echt verfügbar, 1.450 kg ("Geplant", 58 Stk. à 25 kg) → korrigiert
// auf exakt 0 kg (vorher fälschlich 91 Beutel freigegeben).
{
  const lots = {
    'A00116': [],
    'FRUKT-PL-9': [{ status: 'Geplant', verfuegbar: 58, standort: 'Main site' }],
  };
  const es = computeExpiredStockMapsFrom(lots, TODAY);
  const rawKg = 0 - excludedStockOf(es, 'A00116');
  const pool9Stk = 58 - excludedStockOf(es, 'FRUKT-PL-9');
  const poolKg = rawKg + pool9Stk * 25;
  assertEqual(poolKg, 0, 'Fruktose: poolKg korrigiert auf 0 kg (nicht 1.450 kg)');
}

// ─── Fall 3: Glycin (Original-Fehlermeldung, 16.12.2026) ───────────────────
// 22 kg echt verfügbar + 475 kg ("Geplant", 19 Stk. à 25 kg) → korrigiert
// auf 22 kg. Zusätzlich: eine "Geplant"-Charge auf der Fertigware
// GLYCI-PL-5 selbst (254 Stk, Output der bereits angelegten, noch nicht
// fertiggemeldeten Wochen-MO) darf nicht als aktueller Fertigware-Bestand
// zählen.
{
  const lots = {
    'A00087': [{ status: 'Empfangen', verfuegbar: 22, standort: 'Main site' }],
    'GLYCI-PL-9': [{ status: 'Geplant', verfuegbar: 19, standort: 'Main site' }],
    'GLYCI-PL-5': [
      { status: 'Empfangen', verfuegbar: 53, standort: 'Main site' },
      { status: 'Geplant', verfuegbar: 254, standort: 'Main site' },
    ],
  };
  const es = computeExpiredStockMapsFrom(lots, TODAY);
  const rawKg = 22 - excludedStockOf(es, 'A00087');
  const pool9Stk = 19 - excludedStockOf(es, 'GLYCI-PL-9');
  const poolKg = rawKg + pool9Stk * 25;
  assertEqual(poolKg, 22, 'Glycin: poolKg korrigiert auf 22 kg (nicht 497 kg)');
  const glyci5Available = 307 - excludedStockOf(es, 'GLYCI-PL-5');
  assertEqual(glyci5Available, 53, 'Glycin: GLYCI-PL-5-Fertigwarenbestand ohne die geplante MO-Menge (53, nicht 307)');
}

// ─── Fall 4: "Angefordert" (noch früherer Stand als "Geplant") ────────────
{
  const lots = { 'A00059': [{ status: 'Angefordert', verfuegbar: 24.9, standort: 'Main site' }] };
  const es = computeExpiredStockMapsFrom(lots, TODAY);
  assertEqual(24.9 - excludedStockOf(es, 'A00059'), 0, '"Angefordert"-Charge zählt nicht als verfügbarer Bestand');
}

// ─── Negativtest: "Empfangen" wird NICHT ausgeschlossen ───────────────────
{
  const lots = { 'X': [{ status: 'Empfangen', verfuegbar: 100, standort: 'Main site' }] };
  const es = computeExpiredStockMapsFrom(lots, TODAY);
  assertEqual(excludedStockOf(es, 'X'), 0, '"Empfangen"-Charge bleibt voll als Bestand zählbar (keine Überkorrektur)');
}

// ─── Negativtest: gesperrte Charge bleibt über isLotBlocked erkannt, nicht
// über den Status (orthogonale Prüfungen) ──────────────────────────────────
{
  const lots = { 'Y': [{ status: 'Empfangen', verfuegbar: 10, standort: 'Main site', lagerort: 'Sperrlager Rohware' }] };
  const es = computeExpiredStockMapsFrom(lots, TODAY);
  assertEqual(es.blocked['Y'], 10, 'gesperrte Charge landet in "blocked", unabhängig vom Status');
  assertEqual(es.planned['Y'] || 0, 0, 'gesperrte Charge landet NICHT zusätzlich in "planned"');
}

// ─── Keine Doppelbucharbeit: eine Charge zählt nur in GENAU einem Topf ────
{
  const lots = { 'Z': [
    { status: 'Geplant', verfuegbar: 7, standort: 'Main site' },
    { status: 'Empfangen', verfuegbar: 5, standort: 'Main site', verfallsdatum: '01.01.2020' }, // abgelaufen
  ] };
  const es = computeExpiredStockMapsFrom(lots, TODAY);
  assertEqual(es.planned['Z'], 7, 'geplante Menge korrekt erfasst');
  assertEqual(es.main['Z'], 5, 'abgelaufene Menge korrekt erfasst');
  assertEqual(excludedStockOf(es, 'Z'), 12, 'Gesamt-Ausschluss = Summe, keine Dopplung (7+5=12)');
}

// ─── Fall 5: fehlender Status (keine Status-Spalte im Export) zählt NICHT
// als verfügbar — David-Vorgabe 16.12.2026, zweite Rückmeldung: kein
// "fail-open" mehr, ein alter Export darf nicht stillschweigend als
// physisch verfügbar interpretiert werden. ─────────────────────────────────
{
  const lots = { 'A00200': [{ status: '', verfuegbar: 50, standort: 'Main site' }] };
  const es = computeExpiredStockMapsFrom(lots, TODAY);
  assertEqual(50 - excludedStockOf(es, 'A00200'), 0, 'Charge ohne Status zählt NICHT als verfügbar (kein fail-open)');
  assertEqual(es.unknown['A00200'], 50, 'Charge ohne Status landet in "unknown" (für die Warnliste sichtbar)');
}

// ─── Fall 6: unbekannter, noch nicht erfasster Statuswert (z.B. ein künftig
// neuer MRPeasy-Status) zählt ebenfalls NICHT als verfügbar ────────────────
{
  const lots = { 'A00201': [{ status: 'Irgendein neuer Status', verfuegbar: 30, standort: 'Main site' }] };
  const es = computeExpiredStockMapsFrom(lots, TODAY);
  assertEqual(30 - excludedStockOf(es, 'A00201'), 0, 'Unbekannter/neuer Statuswert zählt NICHT als verfügbar');
}

// ─── Fall 7 (David-Vorgabe 16.12.2026, Punkt 2): abgelaufene und gesperrte
// Chargen zählen nicht zur PRODUZIERBAREN Rohwarenmenge (poolKg), exakt wie
// die "Geplant"-Fälle oben — selbe Rechnung, nur mit Verfallsdatum/Sperrlager
// statt Status als Ursache. ─────────────────────────────────────────────────
{
  // abgelaufene Rohware + abgelaufener -9-Sack → poolKg = 0
  const lots = {
    'A00210': [{ status: 'Empfangen', verfuegbar: 15, standort: 'Main site', verfallsdatum: '01.01.2020' }],
    'XYZ-PL-9': [{ status: 'Empfangen', verfuegbar: 3, standort: 'Main site', verfallsdatum: '01.01.2020' }],
  };
  const es = computeExpiredStockMapsFrom(lots, TODAY);
  const rawKg = 15 - excludedStockOf(es, 'A00210');
  const pool9Stk = 3 - excludedStockOf(es, 'XYZ-PL-9');
  const poolKg = rawKg + pool9Stk * 25;
  assertEqual(poolKg, 0, 'Abgelaufene Rohware/Sack zählen nicht zur produzierbaren Menge (poolKg = 0)');
}
{
  // gesperrte (nicht abgelaufene) Rohware + gesperrter -9-Sack → poolKg = 0
  const lots = {
    'A00211': [{ status: 'Empfangen', verfuegbar: 40, standort: 'Main site', lagerort: 'Sperrlager Rohware' }],
    'ABC-PL-9': [{ status: 'Empfangen', verfuegbar: 2, standort: 'Main site', lagerort: 'Sperrlager Rohware' }],
  };
  const es = computeExpiredStockMapsFrom(lots, TODAY);
  const rawKg = 40 - excludedStockOf(es, 'A00211');
  const pool9Stk = 2 - excludedStockOf(es, 'ABC-PL-9');
  const poolKg = rawKg + pool9Stk * 25;
  assertEqual(poolKg, 0, 'Gesperrte Rohware/Sack zählen nicht zur produzierbaren Menge (poolKg = 0)');
}

console.log(failed === 0 ? '\nALLE TESTS BESTANDEN' : `\n${failed} TEST(S) FEHLGESCHLAGEN`);
process.exit(failed === 0 ? 0 : 1);
