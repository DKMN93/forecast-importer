require('dotenv').config();

// Persistenter Datenpfad — auf Railway: DATA_DIR=/data (Railway Volume), lokal: __dirname
const DATA_DIR = process.env.DATA_DIR || __dirname;
if (DATA_DIR !== __dirname && !require('fs').existsSync(DATA_DIR))
  require('fs').mkdirSync(DATA_DIR, { recursive: true });

const express  = require('express');
const fs       = require('fs');
const path     = require('path');
const crypto   = require('crypto');

const SERVER_START = new Date().toISOString();
const fetch    = require('node-fetch');
const helmet   = require('helmet');

const xlsx           = require('xlsx');
const multer         = require('multer');
const upload         = multer({ storage: multer.memoryStorage(), limits: { fileSize: 10 * 1024 * 1024 } }); // max 10 MB
const ShopifyClient  = require('./lib/shopify');
const { calculateForecast, aggregateByBaseSku, getWeeklySummary, getBaseSku } = require('./lib/forecast');

const app = express();

// ─── Security Headers ─────────────────────────────────────────────────────────
app.use(helmet({ contentSecurityPolicy: false }));

// ─── Authentifizierung ────────────────────────────────────────────────────────
const APP_PASSWORD = process.env.APP_PASSWORD;
const APP_USERNAME = process.env.APP_USERNAME || 'admin';

// In Produktion (z.B. Railway) darf die App nie ohne Passwort laufen —
// sonst sind Business-Daten und der Shopify-OAuth-Flow offen im Netz erreichbar.
if (process.env.NODE_ENV === 'production' && !APP_PASSWORD) {
  console.error('✗ APP_PASSWORD ist in Produktion nicht gesetzt. Server wird nicht gestartet.');
  process.exit(1);
}

function requireAuth(req, res, next) {
  if (!APP_PASSWORD) return next(); // Kein Passwort gesetzt → lokal ohne Auth
  const auth = req.headers['authorization'];
  if (!auth || !auth.startsWith('Basic ')) {
    res.set('WWW-Authenticate', 'Basic realm="Forecast Tool"');
    return res.status(401).send('Authentifizierung erforderlich');
  }
  const decoded = Buffer.from(auth.slice(6), 'base64').toString();
  const colonIdx = decoded.indexOf(':');
  const user = decoded.slice(0, colonIdx);
  const pass = decoded.slice(colonIdx + 1);
  if (user !== APP_USERNAME || pass !== APP_PASSWORD) {
    res.set('WWW-Authenticate', 'Basic realm="Forecast Tool"');
    return res.status(401).send('Falscher Benutzername oder Passwort');
  }
  next();
}

app.use(requireAuth);
app.use(express.json());
app.use(express.static(path.join(__dirname, 'public')));

// ─── Basis-URL für OAuth Callbacks ────────────────────────────────────────────
const BASE_URL = (process.env.BASE_URL || 'http://localhost:3000').replace(/\/$/, '');

// Config-Datei (API-Keys werden lokal gespeichert)
const CONFIG_FILE = path.join(DATA_DIR, 'config.json');
const LOG_FILE    = path.join(DATA_DIR, 'update-log.json');

function loadConfig() {
  let cfg = {};
  try { cfg = JSON.parse(fs.readFileSync(CONFIG_FILE, 'utf8')); } catch {}
  // Env vars überschreiben gespeicherte Werte (für Railway Deployment)
  if (process.env.SHOPIFY_DOMAIN) cfg.shopifyDomain = process.env.SHOPIFY_DOMAIN;
  if (process.env.SHOPIFY_TOKEN)  cfg.shopifyToken  = process.env.SHOPIFY_TOKEN;
  if (process.env.SHOPIFY_CLIENT_ID)     cfg.shopifyClientId     = process.env.SHOPIFY_CLIENT_ID;
  if (process.env.SHOPIFY_CLIENT_SECRET) cfg.shopifyClientSecret = process.env.SHOPIFY_CLIENT_SECRET;
  return cfg;
}

function saveConfig(cfg) {
  fs.writeFileSync(CONFIG_FILE, JSON.stringify(cfg, null, 2));
}

function loadLog() {
  try { return JSON.parse(fs.readFileSync(LOG_FILE, 'utf8')); }
  catch { return []; }
}

function appendLog(entry) {
  const log = loadLog();
  log.unshift({ ...entry, timestamp: new Date().toISOString() });
  fs.writeFileSync(LOG_FILE, JSON.stringify(log.slice(0, 50), null, 2)); // max 50 Einträge
}

// ─── Shopify OAuth ────────────────────────────────────────────────────────────

// In-Memory State-Speicher (verhindert CSRF, TTL 10 Min)
const pendingOAuthStates = new Map();

// Schritt 1: User zu Shopify weiterleiten
app.get('/auth/shopify', (req, res) => {
  const cfg = loadConfig();
  if (!cfg.shopifyDomain || !cfg.shopifyClientId) {
    return res.redirect('/?error=Bitte+zuerst+Shop-Domain+und+Client-ID+eintragen');
  }
  const state = crypto.randomBytes(16).toString('hex');
  pendingOAuthStates.set(state, Date.now());
  // Alte States aufräumen (älter als 10 Minuten)
  for (const [s, t] of pendingOAuthStates) {
    if (Date.now() - t > 10 * 60 * 1000) pendingOAuthStates.delete(s);
  }
  const params = new URLSearchParams({
    client_id:    cfg.shopifyClientId,
    scope:        'read_orders',
    redirect_uri: `${BASE_URL}/auth/callback`,
    state
  });
  res.redirect(`https://${cfg.shopifyDomain}/admin/oauth/authorize?${params}`);
});

// Schritt 2: Shopify leitet zurück mit Code → Token holen
app.get('/auth/callback', async (req, res) => {
  const { code, shop, state } = req.query;
  if (!code || !shop) return res.redirect('/?error=OAuth+fehlgeschlagen');

  // State validieren (CSRF-Schutz)
  if (!state || !pendingOAuthStates.has(state)) {
    return res.redirect('/?error=OAuth+Sicherheitsfehler:+Ungültiger+State');
  }
  pendingOAuthStates.delete(state);

  const cfg = loadConfig();

  // shop muss exakt der konfigurierte Shop sein (verhindert SSRF: sonst könnte
  // ein Angreifer client_id/client_secret an eine beliebige Domain schicken lassen)
  if (!/^[a-z0-9-]+\.myshopify\.com$/i.test(shop) || shop !== cfg.shopifyDomain) {
    return res.redirect('/?error=OAuth+Sicherheitsfehler:+Ungültiger+Shop');
  }

  try {
    const tokenRes = await fetch(`https://${shop}/admin/oauth/access_token`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({
        client_id:     cfg.shopifyClientId,
        client_secret: cfg.shopifyClientSecret,
        code
      })
    });
    const data = await tokenRes.json();
    if (!data.access_token) throw new Error(JSON.stringify(data));

    cfg.shopifyDomain = shop;
    cfg.shopifyToken  = data.access_token;
    saveConfig(cfg);
    res.redirect('/?connected=shopify');
  } catch (e) {
    res.redirect('/?error=Token+Fehler:+' + encodeURIComponent(e.message));
  }
});

// ─── Config Endpoints ────────────────────────────────────────────────────────

app.get('/api/config', (req, res) => {
  const cfg = loadConfig();
  res.json({
    shopifyDomain:     cfg.shopifyDomain || '',
    shopifyToken:      cfg.shopifyToken ? '***' : '',
    targetMonths:      cfg.targetMonths  || cfg.targetWeeks || 2,
    forecastDays:      cfg.forecastDays  || 90,
    lieferzeitWochen:  cfg.lieferzeitWochen || 2,
    // Lager-Zielreichweiten (Tage) — Standardwerte David-Vorgabe 29.11.2026
    rohwareTargetDays: cfg.rohwareTargetDays || 42,
    anbruchTargetDays: cfg.anbruchTargetDays || 21,
    fbmTargetDays:     cfg.fbmTargetDays     || 21,
    // Ad-hoc-Fertigware (Tempo-Klasse mitteldreher/langsamdreher, siehe tier):
    // eigener, bewusst niedrigerer Zielwert als FBM-Lagerartikel (schnelldreher)
    // — produziert wird hier nur zum konkreten Kundenauftrag, kein Vorrat auf
    // Zielreichweite. 0 heißt explizit: kein Lagerpuffer vorgesehen.
    adHocFbmTargetDays: cfg.adHocFbmTargetDays ?? 0,
    fbaTargetDays:     cfg.fbaTargetDays     || 42,
    minVelocityForStock: cfg.minVelocityForStock || 10,
    adHocMaxVelocity:  cfg.adHocMaxVelocity  || 5,
    configured:        !!(cfg.shopifyDomain && cfg.shopifyToken),
    deployedAt:        SERVER_START,
  });
});

app.post('/api/config', (req, res) => {
  const cfg = loadConfig();
  const { shopifyDomain, shopifyToken, shopifyClientId, shopifyClientSecret,
          targetMonths, forecastDays, lieferzeitWochen,
          rohwareTargetDays, anbruchTargetDays, fbmTargetDays, adHocFbmTargetDays, fbaTargetDays, minVelocityForStock, adHocMaxVelocity } = req.body;

  if (shopifyDomain)       cfg.shopifyDomain       = shopifyDomain.replace(/^https?:\/\//, '').replace(/\/$/, '');
  if (shopifyClientId)     cfg.shopifyClientId     = shopifyClientId;
  if (shopifyClientSecret && shopifyClientSecret !== '***') cfg.shopifyClientSecret = shopifyClientSecret;
  if (shopifyToken && shopifyToken !== '***')       cfg.shopifyToken        = shopifyToken;
  if (targetMonths)        cfg.targetMonths        = parseFloat(targetMonths);
  if (forecastDays)        cfg.forecastDays        = parseInt(forecastDays);
  if (lieferzeitWochen)    cfg.lieferzeitWochen    = parseFloat(lieferzeitWochen);
  if (rohwareTargetDays)   cfg.rohwareTargetDays   = parseInt(rohwareTargetDays);
  if (anbruchTargetDays)   cfg.anbruchTargetDays   = parseInt(anbruchTargetDays);
  if (fbmTargetDays)       cfg.fbmTargetDays       = parseInt(fbmTargetDays);
  if (adHocFbmTargetDays !== undefined && adHocFbmTargetDays !== '') cfg.adHocFbmTargetDays = parseInt(adHocFbmTargetDays);
  if (fbaTargetDays)       cfg.fbaTargetDays       = parseInt(fbaTargetDays);
  if (minVelocityForStock !== undefined && minVelocityForStock !== '') cfg.minVelocityForStock = parseFloat(minVelocityForStock);
  if (adHocMaxVelocity !== undefined && adHocMaxVelocity !== '') cfg.adHocMaxVelocity = parseFloat(adHocMaxVelocity);

  saveConfig(cfg);
  res.json({ ok: true });
});

// ─── Connection Test ──────────────────────────────────────────────────────────

app.get('/api/test', async (req, res) => {
  try {
    const cfg = loadConfig();
    if (!cfg.shopifyDomain || !cfg.shopifyToken) throw new Error('Shopify nicht konfiguriert');
    const shopify = new ShopifyClient(cfg.shopifyDomain, cfg.shopifyToken);
    const result = await shopify.testConnection();
    res.json({ shopify: { ok: true, ...result } });
  } catch (e) {
    res.json({ shopify: { ok: false, error: e.message } });
  }
});

// ─── Dashboard Data ───────────────────────────────────────────────────────────

app.get('/api/dashboard', async (req, res) => {
  try {
    const cfg = loadConfig();
    if (!cfg.shopifyDomain || !cfg.shopifyToken) throw new Error('Shopify nicht konfiguriert');
    const shopify     = new ShopifyClient(cfg.shopifyDomain, cfg.shopifyToken);
    const days        = parseInt(req.query.days) || cfg.forecastDays || 90;
    const targetMonths = cfg.targetMonths || 2;
    const months      = days / 30;

    const lineItems = await shopify.getLineItems(days);
    const weeklySummary = getWeeklySummary(lineItems);

    const artData  = loadArticles();
    const artItems = artData.items || {};
    // Nicht bestätigte (Geplant/Angefordert/Abgebrochen/RMA), abgelaufene
    // und gesperrte Chargen gehören nicht zum verfügbaren Bestand —
    // dieselbe zentrale Bereinigung wie in /api/wochenplanung
    // (David-Vorgabe 16.12.2026).
    const expiredStock = computeExpiredStockMaps();
    const availOf = nr => ((artItems[nr] || {}).available || 0) - excludedStockOf(expiredStock, nr);

    // Aggregation per SKU
    const skuMap = {};
    for (const item of lineItems) {
      if (!skuMap[item.sku]) skuMap[item.sku] = { sku: item.sku, title: item.title, kg: 0, qty: 0, revenue: 0 };
      skuMap[item.sku].kg      += item.kg;
      skuMap[item.sku].qty     += item.qty;
      skuMap[item.sku].revenue += item.price;
    }

    const totalKg      = +lineItems.reduce((a, b) => a + b.kg, 0).toFixed(1);
    const totalRevenue = +lineItems.reduce((a, b) => a + b.price, 0).toFixed(2);
    const totalBeutel  = lineItems.reduce((a, b) => a + b.qty, 0);
    const avgKgMonth   = +(totalKg / months).toFixed(1);
    const avgRevMonth  = +(totalRevenue / months).toFixed(2);
    const avgBeutelDay = +(totalBeutel / days).toFixed(1);

    // Lager-Alerts: Artikel unter Mindestbestand (based on available, not inStock)
    const stockAlerts = Object.values(artItems)
      .filter(a => a.minQty > 0 && availOf(a.nr) < a.minQty)
      .map(a => ({
        nr: a.nr, name: a.name, group: a.group, unit: a.unit,
        inStock: a.inStock, available: availOf(a.nr), minQty: a.minQty,
        deficit: +(a.minQty - availOf(a.nr)).toFixed(1)
      }))
      .sort((a, b) => (b.deficit / b.minQty) - (a.deficit / a.minQty));

    // Reichweite-Alerts: unter Ziel (based on available)
    const rwAlerts = Object.values(skuMap)
      .filter(s => {
        const art = artItems[s.sku];
        if (!art) return false;
        const avgPM = s.qty / months;
        const rw = avgPM > 0 ? availOf(s.sku) / avgPM : 99;
        return rw < targetMonths;
      }).length;

    // Top SKUs
    const topByKg  = Object.values(skuMap).sort((a,b) => b.kg - a.kg).slice(0, 10)
      .map(s => ({ ...s, kg: +s.kg.toFixed(1), revenue: +s.revenue.toFixed(2), avgKgPM: +(s.kg/months).toFixed(1) }));
    const topByRev = Object.values(skuMap).sort((a,b) => b.revenue - a.revenue).slice(0, 10)
      .map(s => ({ ...s, kg: +s.kg.toFixed(1), revenue: +s.revenue.toFixed(2) }));

    // Langsamdreher: nur Fertigware mit Bestand, wo Reichweite nicht berechenbar
    // oder > 2× Ziel-Reichweite. Rohstoffe + Verpackung werden ausgeschlossen.
    const deadStock = Object.values(artItems)
      .filter(a => a.group === 'Fertigware' && availOf(a.nr) > 0)
      .map(a => {
        const s      = skuMap[a.nr];
        const avgPM  = s ? s.qty / months : 0;
        const rw     = avgPM > 0 ? +(availOf(a.nr) / avgPM).toFixed(1) : null;
        return { nr: a.nr, name: a.name, inStock: a.inStock, available: availOf(a.nr), unit: a.unit, avgPM: +avgPM.toFixed(1), reichweite: rw };
      })
      .filter(a => a.reichweite === null || a.reichweite > targetMonths * 2)
      .sort((a, b) => (b.reichweite ?? 9999) - (a.reichweite ?? 9999))
      .slice(0, 30);

    // Monatlicher Verlauf (wöchentlich aus weeklySummary)
    const byBase = aggregateByBaseSku(lineItems, days / 7);

    // Produktionsklassen: verkaufte Beutel + dynamische Produktionszeit pro Abfüllklasse
    // zuProduzieren = MAX(0, Zielbestand − verfügbar), wobei Zielbestand = Ø/Monat × targetMonths
    const klassenMap = {};
    for (const [sku, s] of Object.entries(skuMap)) {
      const art = artItems[sku];
      if (!art || !art.abfuellklasse) continue;
      const kl = art.abfuellklasse;
      if (!klassenMap[kl]) klassenMap[kl] = { klasse: kl, fuellrate: art.fuellrateProStunde || 0, beutelVerkauft: 0, zuProduzieren: 0, zielbestand: 0 };
      klassenMap[kl].beutelVerkauft += s.qty;
      const avgPerMonth = s.qty / months;
      const sollBestand = avgPerMonth * targetMonths;
      const deficit = Math.max(0, Math.ceil(sollBestand - availOf(sku)));
      klassenMap[kl].zuProduzieren += deficit;
      klassenMap[kl].zielbestand   += Math.ceil(sollBestand);
    }
    const produktionsklassen = Object.values(klassenMap)
      .filter(k => k.beutelVerkauft > 0 || k.zuProduzieren > 0)
      .map(k => ({
        klasse:             k.klasse,
        fuellrate:          k.fuellrate,
        beutelVerkauft:     k.beutelVerkauft,
        beutelProTag:       +(k.beutelVerkauft / days).toFixed(1),
        zielbestand:        k.zielbestand,
        zuProduzieren:      k.zuProduzieren,
        produktionsstunden: k.fuellrate > 0 ? +(k.zuProduzieren / k.fuellrate).toFixed(1) : null,
        targetMonths,
      }))
      .sort((a, b) => a.klasse.localeCompare(b.klasse));

    res.json({
      period: { days, months: +months.toFixed(1), targetMonths },
      summary: {
        totalKg, totalRevenue, avgKgMonth, avgRevMonth, totalBeutel, avgBeutelDay,
        uniqueSkus:    new Set(lineItems.map(l => l.sku)).size,
        totalOrders:   lineItems.length,
        stockAlerts:   stockAlerts.length,
        rwAlerts,
        deadStockCount: deadStock.length, deadStockTarget: targetMonths * 2,
        articlesLoaded: Object.keys(artItems).length > 0,
        lastFetch:     new Date().toISOString(),
      },
      weeklySummary,
      topByKg,
      topByRev,
      stockAlerts: stockAlerts.slice(0, 20),
      deadStock,
      rohstoffe: byBase.slice(0, 20),
      produktionsklassen,
    });
  } catch (e) {
    console.error(e);
    res.status(500).json({ error: e.message });
  }
});



// ─── MRPeasy CSV Parser (shared) ─────────────────────────────────────────────

// Zeichenweiser Parser statt Zeilen-Split: MRPeasy-Exporte k\u00F6nnen Felder mit
// eingebetteten Zeilenumbr\u00FCchen enthalten (z.B. "Zugewiesen an" bei
// Fertigungsauftr\u00E4gen, "Lieferant" bei Artikeln, Positionsnotizen bei
// Bestellungen) \u2014 ein einfacher Split an "\n" zerrei\u00DFt solche Datens\u00E4tze.
// An echten Exporten verifiziert (27.11.2026): articles_*.csv (18 von 1429
// Zeilen betroffen) und purchase_orders_*.csv (30 von 396) hatten dadurch
// nachweislich falsch zugeordnete Spalten; stock_lots_*.csv und parts_*.csv
// waren an denselben Exporten unauff\u00E4llig. Identische Logik wie die bereits
// bew\u00E4hrte I.parse-Funktion aus den MRPeasy-Browser-Skripten.
function parseCsvRobust(text) {
  const rows = [];
  let row = [], f = '', q = false;
  for (let i = 0; i < text.length; i++) {
    const c = text[i];
    if (q) {
      if (c === '"') { if (text[i + 1] === '"') { f += '"'; i++; } else q = false; }
      else f += c;
    } else if (c === '"') q = true;
    else if (c === ';') { row.push(f); f = ''; }
    else if (c === '\n') { row.push(f); rows.push(row); row = []; f = ''; }
    else if (c !== '\r') f += c;
  }
  if (f || row.length) { row.push(f); rows.push(row); }
  return rows.filter(r => r.length > 1 || r[0] !== '');
}

function parseMrpCsv(buffer) {
  const text = buffer.toString('utf8').replace(/^\uFEFF/, '');
  const rows = parseCsvRobust(text);
  if (!rows.length) throw new Error('Leere Datei');
  return { headers: rows[0], rows: rows.slice(1) };
}

// Robuste Zahl-Konvertierung für Import-Spalten (Mengen, kg, Kosten etc.).
// Grund: die bisherigen 8 Inline-Kopien (nur `replace(',', '.')`) gingen davon
// aus, dass Werte NIE eine Tausendertrennung haben (MRPeasy-Exporte bestätigt
// flach ohne Gruppierung, z.B. "11884,9" nicht "11.884,9" — siehe
// articles.json SKU A00133). Sellerboard/Amazon-Quellen (FBA/FBM-Stock,
// Shipments) können aber im englischen Format liefern ("1,234.56"). Diese
// Funktion erkennt beide Formate, statt nur Komma→Punkt zu tauschen.
// Warnt einmalig je exakt mehrdeutigem Rohwert (einzelner Trenner + genau 3
// Nachkommastellen, z.B. "1.234" oder "1,234") — hier lässt sich aus dem Wert
// allein nicht entscheiden, ob Tausendergruppierung oder Dezimaltrenner
// gemeint ist. Echte MRPeasy-/Sellerboard-Exporte haben das bisher nie
// gezeigt (siehe Kommentar unten); taucht es doch auf, soll es sichtbar in
// den Logs auftauchen statt still (ggf. falsch) interpretiert zu werden.
const _warnedAmbiguousNumbers = new Set();
function warnAmbiguousNumber(raw, interpretedAs) {
  if (_warnedAmbiguousNumbers.has(raw)) return;
  _warnedAmbiguousNumbers.add(raw);
  console.warn(`[parseNumberRobust] Mehrdeutiger Zahlwert "${raw}" — als ${interpretedAs} interpretiert, bitte Quelle/Format prüfen.`);
}

function parseNumberRobust(v) {
  if (v === null || v === undefined) return 0;
  let s = String(v).trim();
  if (s === '') return 0;
  const lastComma = s.lastIndexOf(',');
  const lastDot   = s.lastIndexOf('.');
  if (lastComma !== -1 && lastDot !== -1) {
    // Beide Trenner vorhanden — der zuletzt stehende ist der Dezimaltrenner,
    // der andere reine Tausendergruppierung (z.B. "1.234,56" oder "1,234.56").
    s = (lastComma > lastDot)
      ? s.replace(/\./g, '').replace(',', '.')
      : s.replace(/,/g, '');
  } else if (lastComma !== -1) {
    // Nur Komma: mehrere Kommas oder genau 3 Nachkommastellen → englische
    // Tausendergruppierung ("1,234" = 1234); sonst deutscher Dezimaltrenner.
    const afterLastComma = s.length - lastComma - 1;
    const commaCount = s.split(',').length - 1;
    if (commaCount === 1 && afterLastComma === 3) warnAmbiguousNumber(s, 'Tausendergruppierung');
    s = (commaCount > 1 || afterLastComma === 3) ? s.replace(/,/g, '') : s.replace(',', '.');
  } else if (lastDot !== -1) {
    // Nur Punkt: mehrere Punkte → Tausendergruppierung, alle entfernen.
    // Ein einzelner Punkt bleibt Dezimaltrenner (deckt sowohl "1234.56" als
    // auch die bestätigt ungruppierten MRPeasy-Werte wie "11884.9" ab).
    const dotCount = s.split('.').length - 1;
    if (dotCount > 1) {
      s = s.replace(/\./g, '');
    } else if (s.length - lastDot - 1 === 3) {
      warnAmbiguousNumber(s, 'Dezimalzahl');
    }
  }
  const n = parseFloat(s);
  return isNaN(n) ? 0 : n;
}

// ─── MRPeasy CSV Upload ───────────────────────────────────────────────────────

const STOCK_FILE         = path.join(DATA_DIR, 'stock.json');
const STOCK_FULL_FILE    = path.join(DATA_DIR, 'stock-full.json');
const FBA_STOCK_FILE     = path.join(DATA_DIR, 'fba-stock.json');
const FBA_SHIPMENTS_FILE = path.join(DATA_DIR, 'fba-shipments.json');
const PO_FILE            = path.join(DATA_DIR, 'purchase-orders.json');
const STOCK_LOTS_FILE     = path.join(DATA_DIR, 'stock-lots.json');
const MO_FILE             = path.join(DATA_DIR, 'production-orders.json');
const STOCK_HISTORY_FILE  = path.join(DATA_DIR, 'stock-history.json');
const EXCLUDED_ORDERS_FILE = path.join(DATA_DIR, 'excluded-orders.json');
const B2B_FREIGABE_FILE    = path.join(DATA_DIR, 'b2b-freigabe.json');

function loadStock() {
  try { return JSON.parse(fs.readFileSync(STOCK_FILE, 'utf8')); }
  catch { return {}; }
}
function loadStockFull() {
  try { return JSON.parse(fs.readFileSync(STOCK_FULL_FILE, 'utf8')); }
  catch { return { items: [] }; }
}
function loadFbaStock() {
  try { return JSON.parse(fs.readFileSync(FBA_STOCK_FILE, 'utf8')); }
  catch { return {}; }
}
function loadFbaShipments() {
  try { return JSON.parse(fs.readFileSync(FBA_SHIPMENTS_FILE, 'utf8')); }
  catch { return { shipments: [], inTransit: {} }; }
}
function loadPurchaseOrders() {
  try { return JSON.parse(fs.readFileSync(PO_FILE, 'utf8')); }
  catch { return { incoming: {} }; }
}
function loadProductionOrders() {
  try { return JSON.parse(fs.readFileSync(MO_FILE, 'utf8')); }
  catch { return { open: {} }; }
}

// ─── Bestands-Historie (Out-of-Stock-Tracking) ───────────────────────────────
// Sammelt ab sofort einen Tages-Snapshot je SKU (Main + FBA), dauerhaft auf dem
// Railway-Volume. Bewusst noch KEINE automatische Forecast-Korrektur — nur
// Rohdaten für eine spätere Auswertung. Ein fehlender Tag bedeutet "kein
// Snapshot", nicht "Bestand 0" (Aufrufer müssen das selbst so behandeln).
// Lokaler Nullbestand ist wegen der In-Time-Produktion kein verlässliches
// Stockout-Signal — die Historie wird trotzdem für beide Lager gesammelt.
function loadStockHistory() {
  try { return JSON.parse(fs.readFileSync(STOCK_HISTORY_FILE, 'utf8')); }
  catch { return { days: {} }; }
}
function appendStockHistorySnapshot(kind, snapshotMap) {
  const hist = loadStockHistory();
  const todayKey = new Date().toISOString().slice(0, 10);
  if (!hist.days[todayKey]) hist.days[todayKey] = {};
  hist.days[todayKey][kind] = snapshotMap; // mehrfacher Upload am selben Tag überschreibt
  fs.writeFileSync(STOCK_HISTORY_FILE, JSON.stringify(hist, null, 2));
}

// ─── Ausgeschlossene Bestellungen (B2B-Ausreißer) ────────────────────────────
// Einfachste Umsetzung bewusst ohne automatische Ausreißererkennung: David
// trägt einzelne Shopify-Bestellnummern (orderName, z.B. "#1234") manuell ein,
// deren Mengen dann aus JEDER Verkaufsgeschwindigkeits-Berechnung in
// buildWochenplanungData herausgerechnet werden (FBM-Zielbestand UND
// -9-Direktverkauf) — regulärer B2C-Absatz bleibt unberührt, wiederkehrende
// B2B-Bedarfe lassen sich einfach NICHT ausschließen (dann fließen sie normal
// ein). Betrifft nur die Forecast-Berechnung, nicht offene Bestellungen —
// die zählen laut MRPeasy-Bestand ("Verfügbar") ohnehin weiter mit.
function loadExcludedOrders() {
  try { return JSON.parse(fs.readFileSync(EXCLUDED_ORDERS_FILE, 'utf8')); }
  catch { return { orders: [] }; }
}
function saveExcludedOrders(data) {
  fs.writeFileSync(EXCLUDED_ORDERS_FILE, JSON.stringify(data, null, 2));
}

app.get('/api/excluded-orders', (req, res) => res.json(loadExcludedOrders()));

app.post('/api/excluded-orders', (req, res) => {
  const { orderName, reason } = req.body;
  if (!orderName || !String(orderName).trim()) return res.status(400).json({ error: 'orderName fehlt' });
  const data = loadExcludedOrders();
  const name = String(orderName).trim();
  if (data.orders.some(o => o.orderName === name)) return res.status(400).json({ error: 'Bestellung ist schon ausgeschlossen' });
  data.orders.push({ orderName: name, reason: (reason || '').trim(), addedAt: new Date().toISOString() });
  saveExcludedOrders(data);
  res.json({ ok: true, orders: data.orders });
});

app.delete('/api/excluded-orders/:orderName', (req, res) => {
  const data = loadExcludedOrders();
  const name = decodeURIComponent(req.params.orderName);
  data.orders = data.orders.filter(o => o.orderName !== name);
  saveExcludedOrders(data);
  res.json({ ok: true, orders: data.orders });
});

// ─── B2B-Forecast-Freigabe (wiederkehrender Großhandel/-9-Direktverkauf) ─────
// Standardmäßig lösen B2B-Direktverkäufe (-9-Sack an Großhandel) KEINEN
// prognostizierten Sicherheitsbestand und keine vorsorgliche Demontage/
// Einkauf aus — nur reguläre B2C-Nachfrage, geplante Fertigwarenproduktion
// und FBA bleiben automatisch forecastrelevant. Ausnahme: Rohstoffe mit
// nachweislich wiederkehrendem B2B-Bedarf werden hier manuell freigegeben
// (einfache Positivliste je Rohware-Artikelnr., keine automatische
// Ausreißererkennung). Konkrete offene Bestellungen zählen davon unabhängig
// immer (laufen über MRPeasys "Verfügbar"/offene POs, nicht über diese Liste).
function loadB2bFreigabe() {
  try { return JSON.parse(fs.readFileSync(B2B_FREIGABE_FILE, 'utf8')); }
  catch { return { rohwareNrs: [] }; }
}
function saveB2bFreigabe(data) {
  fs.writeFileSync(B2B_FREIGABE_FILE, JSON.stringify(data, null, 2));
}

app.get('/api/b2b-freigabe', (req, res) => res.json(loadB2bFreigabe()));

app.post('/api/b2b-freigabe', (req, res) => {
  const { rohwareNr, note } = req.body;
  if (!rohwareNr || !String(rohwareNr).trim()) return res.status(400).json({ error: 'rohwareNr fehlt' });
  const data = loadB2bFreigabe();
  const nr = String(rohwareNr).trim();
  if (data.rohwareNrs.some(r => r.rohwareNr === nr)) return res.status(400).json({ error: 'Schon freigegeben' });
  data.rohwareNrs.push({ rohwareNr: nr, note: (note || '').trim(), addedAt: new Date().toISOString() });
  saveB2bFreigabe(data);
  res.json({ ok: true, rohwareNrs: data.rohwareNrs });
});

app.delete('/api/b2b-freigabe/:rohwareNr', (req, res) => {
  const data = loadB2bFreigabe();
  const nr = decodeURIComponent(req.params.rohwareNr);
  data.rohwareNrs = data.rohwareNrs.filter(r => r.rohwareNr !== nr);
  saveB2bFreigabe(data);
  res.json({ ok: true, rohwareNrs: data.rohwareNrs });
});
function loadStockLots() {
  try { return JSON.parse(fs.readFileSync(STOCK_LOTS_FILE, 'utf8')); }
  catch { return { lots: {} }; }
}

app.post('/api/upload-stock', upload.single('file'), (req, res) => {
  try {
    if (!req.file) return res.status(400).json({ error: 'Keine Datei' });

    const text = req.file.buffer.toString('utf8').replace(/^\uFEFF/, ''); // BOM entfernen
    const lines = text.split('\n').map(l => l.trim()).filter(Boolean);
    if (!lines.length) return res.status(400).json({ error: 'Leere Datei' });

    // Header parsen (Semikolon-getrennt, mit Anführungszeichen)
    const parseRow = l => l.split(';').map(v => v.replace(/^"|"$/g, '').trim());
    const headers = parseRow(lines[0]);

    // Sprache erkennen (DE oder EN)
    const isDE = headers.includes('Artikelnr.');
    const idx = name => headers.indexOf(name);
    const iSku      = idx(isDE ? 'Artikelnr.'        : 'Part No.');
    const iStock    = idx(isDE ? 'Auf Lager'          : 'In stock');
    const iAvail    = idx(isDE ? 'Verfügbar'          : 'Available');
    const iName     = idx(isDE ? 'Artikelbezeichnung' : 'Part description');
    const iUnit     = idx(isDE ? 'Maßeinheit'         : 'UoM');
    const iWeight   = idx('Gewicht in kg');
    const iStandort = idx('Standort');
    const iGruppe   = idx('Gruppenname');        // nur Lots-Export
    const iCost     = idx('Kosten pro Einheit'); // nur Lots-Export

    if (iSku === -1 || iStock === -1) return res.status(400).json({ error: 'Unbekanntes CSV-Format' });

    const IGNORIERTE_GRUPPEN = new Set(['Beutel', 'Etiketten', 'Kartons']);
    const pf = parseNumberRobust;

    // stockMain: gefiltert für Planungsberechnungen
    const stockMain    = {};
    // stockFull: vollständig inkl. Packmittel + gewichtete Ø-Kosten für Inventur-Export
    const stockFull    = {}; // key = "standort|SKU"

    for (let i = 1; i < lines.length; i++) {
      const cols    = parseRow(lines[i]);
      // Kein .toUpperCase() hier: Artikel-Import, Stücklisten-Mapping und alle
      // anderen Lookups verwenden die SKU exakt wie im Export (z.B. "glut-pl-9"
      // klein). Uppercasing nur hier hätte den Key stumm von jedem anderen
      // Lookup entkoppelt — betraf bisher exakt die Glutamin-Familie, die als
      // einzige im ganzen Katalog kleingeschrieben geführt wird.
      const sku     = cols[iSku] || '';
      if (!sku) continue;
      const standort = iStandort >= 0 ? cols[iStandort] : 'Main site';
      if (standort === 'Amazon FBA') continue; // ERP-Umbuchung, immer ignorieren

      const gruppe   = iGruppe >= 0 ? cols[iGruppe] : '';
      const inStock  = pf(cols[iStock]);
      const avail    = pf(cols[iAvail]);
      const weight   = pf(cols[iWeight]);
      const cost     = iCost >= 0 ? pf(cols[iCost]) : 0;

      // ── stock-full: alle Standorte, alle Gruppen (inkl. Packmittel) ──
      const fullKey = standort + '|' + sku;
      if (!stockFull[fullKey]) {
        stockFull[fullKey] = {
          sku, standort, name: cols[iName] || '', gruppe,
          unit: cols[iUnit] || 'Stk.', weightKg: weight,
          inStock: 0, available: 0, costSum: 0, costQty: 0,
        };
      }
      stockFull[fullKey].inStock   += inStock;
      stockFull[fullKey].available += avail;
      if (cost > 0 && inStock > 0) {
        stockFull[fullKey].costSum += cost * inStock;
        stockFull[fullKey].costQty += inStock;
      }

      // ── stockMain: Packmittel ausfiltern, für Planung ── Kein "Transit Amazon"-
      // Sonderfall mehr: seit FNSKU-Etiketten direkt bei der Produktion aufs
      // Label kommen, gibt es keine separate Zwischenlager-Stufe mehr — sollte
      // der Standort in einem Export doch nochmal auftauchen, zählt er einfach
      // als normaler Main-Bestand statt eigens behandelt zu werden.
      // Gesperrte Ware (Standort "Quarantänelager / Sperrlage") bleibt in
      // stock-full sichtbar (Inventur/Transparenz), fließt aber NICHT in
      // stockMain/Planung ein (David-Vorgabe 28.11.2026: gesperrte Bestände
      // dürfen nicht automatisch verplant/reserviert werden). Ein Sperr-
      // Lagerort *innerhalb* von Main site (z.B. "Sperrlager Rohware") kann
      // dieser Export nicht erkennen — dafür fehlt hier die Lagerort-Spalte;
      // das deckt stattdessen der Chargen-Import ab (isLotBlocked).
      if (standort.toLowerCase().includes('quarantän') || standort.toLowerCase().includes('sperr')) continue;
      if (IGNORIERTE_GRUPPEN.has(gruppe)) continue;
      if (!stockMain[sku]) stockMain[sku] = { sku, name: cols[iName] || '', unit: cols[iUnit] || 'Stk.', inStock: 0, available: 0, weightKg: weight };
      stockMain[sku].inStock   += inStock;
      stockMain[sku].available += avail;
    }

    const now = new Date().toISOString();
    fs.writeFileSync(STOCK_FILE, JSON.stringify({ updatedAt: now, items: stockMain }, null, 2));
    appendStockHistorySnapshot('main', Object.fromEntries(
      Object.entries(stockMain).map(([sku, v]) => [sku, v.available])
    ));

    // stock-full: gewichteten Ø-Einheitspreis berechnen und speichern
    const fullItemsArr = Object.values(stockFull).map(it => {
      const avgCost = it.costQty > 0 ? +(it.costSum / it.costQty).toFixed(6) : 0;
      return {
        sku: it.sku, standort: it.standort, name: it.name, gruppe: it.gruppe,
        unit: it.unit, weightKg: it.weightKg,
        available: it.available, inStock: it.inStock,
        avgCostPerUnit: avgCost,
        totalValue: +(it.available * avgCost).toFixed(2),
        costSum: it.costSum,  // für globalen Ø-Preis im Inventur-Export
        costQty: it.costQty,
      };
    });
    fs.writeFileSync(STOCK_FULL_FILE, JSON.stringify({ updatedAt: now, items: fullItemsArr }, null, 2));

    res.json({
      ok: true,
      skuCount:     Object.keys(stockMain).length,
      mainSkuCount: Object.keys(stockMain).length,
      language: isDE ? 'DE' : 'EN',
    });
  } catch (e) {
    console.error(e);
    res.status(500).json({ error: e.message });
  }
});

app.get('/api/stock', (req, res) => {
  const s = loadStock();
  res.json(s);
});

// ─── MRPeasy Stock-Lots Upload (Chargen, für Buyback/MHD) ─────────────────────
// Eigener Import neben /api/upload-stock: der normale Stock-Import aggregiert
// über alle Chargen einer SKU hinweg und verliert dabei Charge/Verfallsdatum/
// Lieferant — genau das braucht aber das Buyback-Feature (welche Charge läuft
// wann ab, kam sie von ACT). Nur Lots mit "Auf Lager" > 0 werden behalten.
app.post('/api/upload-stock-lots', upload.single('file'), (req, res) => {
  try {
    if (!req.file) return res.status(400).json({ error: 'Keine Datei' });
    const text = req.file.buffer.toString('utf8').replace(/^﻿/, '');
    const lines = text.split('\n').map(l => l.trim()).filter(Boolean);
    if (!lines.length) return res.status(400).json({ error: 'Leere Datei' });

    const parseRow = l => l.split(';').map(v => v.replace(/^"|"$/g, '').trim());
    const headers = parseRow(lines[0]);
    const idx = name => headers.indexOf(name);

    const iCharge      = idx('Charge');
    const iSku         = idx('Artikelnr.');
    const iStandort    = idx('Standort');
    const iLagerort    = idx('Lagerort');
    const iStock       = idx('Auf Lager');
    const iAvail       = idx('Verfügbar');
    const iStatus      = idx('Status');
    const iExpiry      = idx('Verfallsdatum');
    const iMhd         = idx('Mindestens haltbar bis (MHD)');
    const iLieferantNr = idx('Lieferantennummer');
    const iLieferant   = idx('Lieferant');
    const iActMatch    = idx('ACT Matching ID');

    if (iSku === -1 || iStock === -1) return res.status(400).json({ error: 'Unbekanntes Format – Artikelnr. oder Auf Lager nicht gefunden' });

    const pf = parseNumberRobust;
    const lots = {}; // Artikelnr. → [ { charge, standort, lagerort, aufLager, verfuegbar, status, verfallsdatum, mhd, lieferant, lieferantennummer, actMatchingId } ]

    for (let i = 1; i < lines.length; i++) {
      const cols     = parseRow(lines[i]);
      const sku      = cols[iSku];
      if (!sku) continue;
      const aufLager = pf(cols[iStock]);
      if (aufLager <= 0) continue; // leere Chargen sind für Buyback irrelevant

      if (!lots[sku]) lots[sku] = [];
      lots[sku].push({
        charge:            cols[iCharge] || '',
        standort:          iStandort >= 0 ? (cols[iStandort] || '') : '',
        lagerort:          iLagerort >= 0 ? (cols[iLagerort] || '') : '',
        aufLager,
        verfuegbar:        iAvail  >= 0 ? pf(cols[iAvail]) : aufLager,
        // Chargenstatus (z.B. "Empfangen", "Geplant", "Angefordert", RMA-
        // Stufen) — nur "Empfangen" zählt als physisch da und verwendbar,
        // siehe isLotPlanned/computeExpiredStockMaps.
        status:            iStatus >= 0 ? (cols[iStatus] || '') : '',
        verfallsdatum:     iExpiry >= 0 ? (cols[iExpiry] || '') : '',
        mhd:               iMhd    >= 0 ? (cols[iMhd] || '')    : '',
        lieferant:         iLieferant   >= 0 ? (cols[iLieferant]   || '') : '',
        lieferantennummer: iLieferantNr >= 0 ? (cols[iLieferantNr] || '') : '',
        actMatchingId:     iActMatch >= 0 ? (cols[iActMatch] || '') : '',
      });
    }

    // statusColumnMissing (David-Vorgabe 16.12.2026): fehlt die Status-Spalte
    // im Export komplett, hätte jede Charge sonst status:'' und würde über
    // isLotStatusUnknown zwar korrekt ausgeschlossen, aber nur als viele
    // Einzelwarnungen sichtbar — dieses Flag erlaubt stattdessen einen
    // einzigen, eindeutigen Hinweis (siehe collectStatusWarnings).
    fs.writeFileSync(STOCK_LOTS_FILE, JSON.stringify({ updatedAt: new Date().toISOString(), statusColumnMissing: iStatus === -1, lots }, null, 2));
    res.json({
      ok: true,
      skuCount: Object.keys(lots).length,
      lotCount: Object.values(lots).reduce((s, a) => s + a.length, 0),
    });
  } catch (e) {
    console.error(e);
    res.status(500).json({ error: e.message });
  }
});

app.get('/api/stock-lots', (req, res) => res.json(loadStockLots()));

// ─── MRPeasy Articles Upload ──────────────────────────────────────────────────

const ARTICLES_FILE = path.join(DATA_DIR, 'articles.json');

function loadArticles() {
  try { return JSON.parse(fs.readFileSync(ARTICLES_FILE, 'utf8')); }
  catch { return {}; }
}

app.post('/api/upload-articles', upload.single('file'), (req, res) => {
  try {
    if (!req.file) return res.status(400).json({ error: 'Keine Datei' });
    const { headers, rows } = parseMrpCsv(req.file.buffer);

    // DE-Spalten (aktuell nur DE-Format vorhanden)
    const idx = name => headers.indexOf(name);
    const iNr       = idx('Artikelnr.');
    const iName     = idx('Artikelbezeichnung');
    const iGroup    = idx('Gruppenname');
    const iStock    = idx('Auf Lager');
    const iAvail    = idx('Verfügbar');
    const iMin      = idx('Mindestbestand');
    const iUnit     = idx('Maßeinheit');
    const iWeight   = idx('Gewicht in kg');
    const iLead     = idx('Lieferzeit');
    const iMinProd  = idx('Minimale Herstellmenge');
    const iPurchase = idx('beschaffter Artikel');
    const iAbfuell  = idx('Abfüllklasse');
    const iFuell    = idx('Füllrate Plan pro Stunde');
    const iActive   = idx('ACTIVE');
    const iLieferant   = idx('Lieferant');
    const iLieferantNr = idx('Lieferantennummer');

    if (iNr === -1 || iMin === -1) return res.status(400).json({ error: 'Unbekanntes Format – Artikelnr. oder Mindestbestand nicht gefunden' });

    const pf = parseNumberRobust;
    const articles = {};
    for (const cols of rows) {
      const nr = cols[iNr];
      if (!nr) continue;
      articles[nr] = {
        nr,
        name:        cols[iName]    || '',
        group:       cols[iGroup]   || '',
        inStock:     pf(cols[iStock]),
        available:   pf(cols[iAvail]),
        minQty:      pf(cols[iMin]),
        unit:        cols[iUnit]    || '',
        weightKg:    pf(cols[iWeight]),
        leadTimeDays: pf(cols[iLead]),
        minProdQty:  pf(cols[iMinProd]),
        isPurchased: cols[iPurchase] === '1',
        abfuellklasse:     iAbfuell >= 0 ? (cols[iAbfuell] || '') : '',
        fuellrateProStunde: iFuell   >= 0 ? pf(cols[iFuell])      : 0,
        active:      iActive >= 0 ? (cols[iActive] || '').trim().toLowerCase() === 'ja' : false,
        lieferant:         iLieferant   >= 0 ? (cols[iLieferant]   || '') : '',
        lieferantennummer: iLieferantNr >= 0 ? (cols[iLieferantNr] || '') : '',
      };
    }

    fs.writeFileSync(ARTICLES_FILE, JSON.stringify({ updatedAt: new Date().toISOString(), items: articles }, null, 2));
    const groups = {};
    Object.values(articles).forEach(a => { groups[a.group] = (groups[a.group] || 0) + 1; });
    res.json({ ok: true, total: Object.keys(articles).length, groups });
  } catch (e) {
    console.error(e);
    res.status(500).json({ error: e.message });
  }
});

app.get('/api/articles', (req, res) => res.json(loadArticles()));

// ─── MRPeasy Reorder-CSV Export ───────────────────────────────────────────────
// Erzeugt eine CSV mit vorgeschlagenen Mindestbeständen für alle Artikel.
// Fertigware: Ø/Monat × Ziel-Monate (Stk)
// Rohware:    Ø/Tag × Lieferzeit (kg), aufgerundet auf Einkaufseinheit
app.get('/api/export-reorder-csv', async (req, res) => {
  try {
    const cfg = loadConfig();
    if (!cfg.shopifyDomain || !cfg.shopifyToken) return res.status(400).json({ error: 'Shopify nicht konfiguriert' });

    const shopify      = new ShopifyClient(cfg.shopifyDomain, cfg.shopifyToken);
    const days         = parseInt(req.query.days) || 120; // immer 4 Monate für Rohware-Berechnung
    const targetMonths = parseFloat(req.query.months) || cfg.targetMonths || 2;
    const months       = days / 30;

    const lineItems    = await shopify.getLineItems(days);
    const artData      = loadArticles();
    const artItems     = artData.items || {};
    const partsData    = loadParts();
    const partsMap     = partsData.mapping || {};

    // Gesammelter Output: pro Artikelnr. nur ein Eintrag (kein Duplikat)
    const output = {}; // nr → { name, group, proposed, unit, basis }

    // ── Fertigware: pro Shopify-SKU (nur nicht-Rohstoffe) ────────────────────
    const skuSales = {};
    for (const item of lineItems) {
      if (!skuSales[item.sku]) skuSales[item.sku] = { title: item.title, qty: 0 };
      skuSales[item.sku].qty += item.qty;
    }
    for (const [sku, s] of Object.entries(skuSales)) {
      const art   = artItems[sku];
      const group = art ? art.group : 'Fertigware';
      if (group === 'Rohstoffe') continue; // Rohstoffe nur über BOM-Pfad
      const avgPerMonth = s.qty / months;
      const proposed    = Math.ceil(avgPerMonth * targetMonths);
      output[sku] = { name: art ? art.name : s.title, group, proposed, unit: 'Stk.', basis: `Ø ${avgPerMonth.toFixed(1)} Stk/Mo × ${targetMonths} Mo` };
    }

    // ── Rohware: über Stücklisten-Mapping (kg-basiert, dedupliziert) ─────────
    const rohwareSales = {};
    for (const item of lineItems) {
      const prefix = item.sku.replace(/-\d+$/, '');
      const part   = partsMap[prefix];
      if (!part) continue;
      const nr = part.rohwareNr;
      if (!rohwareSales[nr]) rohwareSales[nr] = { name: part.rohwareName, totalKg: 0 };
      rohwareSales[nr].totalKg += item.kg;
    }
    for (const [nr, r] of Object.entries(rohwareSales)) {
      const art         = artItems[nr];
      const avgKgPerDay = r.totalKg / days;
      const leadTime    = art && art.leadTimeDays > 0 ? art.leadTimeDays : 1;
      const bagSize     = art && art.weightKg > 0 ? art.weightKg : 25; // Sackgröße (20 oder 25 kg)
      const rawKg       = avgKgPerDay * leadTime * 1.5;
      // Aufrunden auf ganze Säcke, mindestens 1 Sack
      const proposed    = Math.max(bagSize, Math.ceil(rawKg / bagSize) * bagSize);
      const einheit     = art ? art.unit || 'kg' : 'kg';
      output[nr] = { name: r.name, group: 'Rohstoffe', proposed, unit: einheit, basis: `Ø ${avgKgPerDay.toFixed(3)} kg/Tag × ${leadTime} Tage LZ × 1,5 → ${Math.ceil(rawKg/bagSize) || 1} Sack(${bagSize}kg)` };
    }

    const rows = [['Artikelnr.', 'Artikelbezeichnung', 'Gruppe', 'Vorgeschlagener Mindestbestand', 'Einheit', 'Berechnungsgrundlage']];
    for (const [nr, o] of Object.entries(output)) {
      rows.push([nr, o.name, o.group, o.proposed, o.unit, o.basis]);
    }

    // CSV ausgeben (Semikolon-getrennt, UTF-8 BOM für Excel)
    const csv = '\uFEFF' + rows.map(r => r.map(v => `"${String(v).replace(/"/g, '""')}"`).join(';')).join('\r\n');
    res.setHeader('Content-Type', 'text/csv; charset=utf-8');
    res.setHeader('Content-Disposition', `attachment; filename="mrpeasy_mindestbestand_${new Date().toISOString().slice(0,10)}.csv"`);
    res.send(csv);
  } catch (e) {
    console.error(e);
    res.status(500).json({ error: e.message });
  }
});

// ─── Excel Export ─────────────────────────────────────────────────────────────

app.get('/api/export', async (req, res) => {
  try {
    const cfg = loadConfig();
    if (!cfg.shopifyDomain || !cfg.shopifyToken) return res.status(400).json({ error: 'Shopify nicht konfiguriert' });

    const shopify      = new ShopifyClient(cfg.shopifyDomain, cfg.shopifyToken);
    const days         = parseInt(req.query.days) || cfg.forecastDays || 90;
    const targetMonths = cfg.targetMonths || 2;
    const months       = days / 30;
    const lineItems    = await shopify.getLineItems(days);

    // Artikel- und Bestandsdaten laden
    const articlesData = loadArticles();
    const articleItems = articlesData.items || {};
    const hasArticles  = Object.keys(articleItems).length > 0;

    // Sheet 1: Mindestbestand pro SKU (Fertigware, in Stk)
    const skuMap = {};
    for (const item of lineItems) {
      if (!skuMap[item.sku]) skuMap[item.sku] = { sku: item.sku, title: item.title, qty: 0, kg: 0 };
      skuMap[item.sku].qty += item.qty;
      skuMap[item.sku].kg  += item.kg;
    }
    const skuHeaders = ['Artikelnr.', 'Produktname', `Verkauf ${days} Tage (Stk)`, 'Ø Stk/Monat', 'Ziel-Monate', 'Vorgeschlagener Mindestbestand'];
    if (hasArticles) skuHeaders.push('Aktueller Mindestbestand', 'Änderung', 'Auf Lager', 'Verfügbar', 'Reichweite (Mo.)');
    const skuRows = [skuHeaders];
    for (const s of Object.values(skuMap).sort((a,b) => b.qty - a.qty)) {
      const avgPM       = s.qty / months;
      const proposedMin = Math.ceil(avgPM * targetMonths);
      const row = [s.sku, s.title, s.qty, +avgPM.toFixed(1), targetMonths, proposedMin];
      if (hasArticles) {
        const art        = articleItems[s.sku];
        const currentMin = art ? art.minQty : '';
        const delta      = art ? proposedMin - art.minQty : '';
        const inStock    = art ? art.inStock : '';
        const avail      = art ? art.available : '';
        const rw         = art && avgPM > 0 ? +((art.available || 0) / avgPM).toFixed(1) : '';
        row.push(currentMin, delta, inStock, avail, rw);
      }
      skuRows.push(row);
    }

    // Sheet 2: Rohstoffe nach Base-SKU (in KG)
    const baseMap = {};
    for (const item of lineItems) {
      const base = getBaseSku(item.sku);
      if (!baseMap[base]) baseMap[base] = { base, kg: 0, qty: 0 };
      baseMap[base].kg  += item.kg;
      baseMap[base].qty += item.qty;
    }
    const baseHeaders = ['Base-SKU (Rohstoff)', `Verbrauch ${days} Tage (KG)`, 'Ø KG/Monat', `Zielbestand (${targetMonths} Mo.) KG`, 'Einheit'];
    if (hasArticles) baseHeaders.push('Aktueller Mindestbestand', 'Auf Lager (KG)', 'Verfügbar (KG)', 'Änderung', 'Reichweite (Mo.)');
    const baseRows = [baseHeaders];
    for (const b of Object.values(baseMap).sort((a,b) => b.kg - a.kg)) {
      const avgKgPM       = b.kg / months;
      const proposedMinKg = +(avgKgPM * targetMonths).toFixed(2);
      const row = [b.base, +b.kg.toFixed(2), +avgKgPM.toFixed(2), proposedMinKg, 'KG'];
      if (hasArticles) {
        const art        = articleItems[b.base];
        const currentMin = art ? art.minQty : '';
        const inStock    = art ? art.inStock : '';
        const avail      = art ? art.available : '';
        const delta      = art ? +(proposedMinKg - art.minQty).toFixed(2) : '';
        const rw         = art && avgKgPM > 0 ? +((art.available || 0) / avgKgPM).toFixed(1) : '';
        row.push(currentMin, inStock, avail, delta, rw);
      }
      baseRows.push(row);
    }

    // Sheet 3: MRPeasy Import (Artikelnr. + neuer Mindestbestand)
    const importRows = [['Artikelnr.', 'Mindestbestand']];
    for (const s of Object.values(skuMap)) {
      const proposedMin = Math.ceil((s.qty / months) * targetMonths);
      importRows.push([s.sku, proposedMin]);
    }

    // Sheet 4: Rohware-Bedarf (Prefix-basiert via -5 Stücklisten-Mapping)
    const partsData = loadParts();
    const partsMap = partsData.mapping || {}; // { 'ERYTH-GR': { rohwareNr, rohwareName } }
    const articlesItems = (loadArticles().items) || {};
    const rohwareMap = {};

    for (const item of lineItems) {
      // Prefix ableiten: ERYTH-GR-5 → ERYTH-GR, ERYTH-GR-1 → ERYTH-GR
      const prefix = item.sku.replace(/-\d+$/, '');
      const part = partsMap[prefix];
      if (!part) continue; // kein Mapping für diesen Prefix

      const nr = part.rohwareNr;
      if (!rohwareMap[nr]) {
        const artRef = articlesItems[nr];
        const einheitKg = artRef ? (artRef.weightKg || 25) : 25;
        rohwareMap[nr] = { nr, name: part.rohwareName, einheitKg, totalKg: 0, prefixes: new Set() };
      }
      // KG direkt aus Line Item (qty × grams bereits korrekt berechnet)
      rohwareMap[nr].totalKg += item.kg;
      rohwareMap[nr].prefixes.add(prefix);
    }

    const hasParts = Object.keys(partsMap).length > 0;
    const rohwareHeaders = ['Rohware Artikelnr.', 'Rohware Bezeichnung', `Verbrauch ${days} Tage (KG)`, 'Ø KG/Monat', `Mindestbestand (${targetMonths} Mo.) KG`, 'Einkaufseinheit (KG)', 'Benötigte Einheiten'];
    const rohwareRows = [rohwareHeaders];
    for (const r of Object.values(rohwareMap).sort((a,b) => b.totalKg - a.totalKg)) {
      const avgKgMonth = r.totalKg / months;
      const mindestbestand = +(avgKgMonth * targetMonths).toFixed(2);
      const einheiten = Math.ceil(mindestbestand / r.einheitKg);
      rohwareRows.push([r.nr, r.name, +r.totalKg.toFixed(2), +avgKgMonth.toFixed(2), mindestbestand, r.einheitKg, einheiten]);
    }
    if (!hasParts) rohwareRows.push(['', '→ Bitte zuerst Stücklisten (parts CSV) hochladen', '', '', '', '', '']);

    const wb = xlsx.utils.book_new();
    const ws1 = xlsx.utils.aoa_to_sheet(skuRows);
    ws1['!cols'] = [{wch:20},{wch:40},{wch:20},{wch:14},{wch:14},{wch:26},{wch:24},{wch:12},{wch:14},{wch:14}];
    const ws2 = xlsx.utils.aoa_to_sheet(baseRows);
    ws2['!cols'] = [{wch:22},{wch:22},{wch:14},{wch:22},{wch:10},{wch:24},{wch:16},{wch:16},{wch:12}];
    const ws3 = xlsx.utils.aoa_to_sheet(importRows);
    ws3['!cols'] = [{wch:20},{wch:20}];
    const ws4 = xlsx.utils.aoa_to_sheet(rohwareRows);
    ws4['!cols'] = [{wch:18},{wch:40},{wch:16},{wch:22},{wch:14},{wch:22},{wch:20},{wch:18}];
    xlsx.utils.book_append_sheet(wb, ws1, 'Fertigware_Mindestbestand');
    xlsx.utils.book_append_sheet(wb, ws2, 'Rohstoffe_KG');
    xlsx.utils.book_append_sheet(wb, ws3, 'MRPeasy_Import');
    xlsx.utils.book_append_sheet(wb, ws4, 'Rohware_Bedarf');

    // Sheet 5: Planung (Rohware → Fertigware Cluster)
    const planPfxSales = {};
    for (const item of lineItems) {
      const prefix = item.sku.replace(/-\d+$/, '');
      if (!planPfxSales[prefix]) planPfxSales[prefix] = {};
      if (!planPfxSales[prefix][item.sku]) planPfxSales[prefix][item.sku] = { title: item.title, qty: 0, kg: 0 };
      planPfxSales[prefix][item.sku].qty += item.qty;
      planPfxSales[prefix][item.sku].kg  += item.kg;
    }
    const planBlocks = {};
    for (const [prefix, rohInfo] of Object.entries(partsMap)) {
      const sales = planPfxSales[prefix];
      if (!sales) continue;
      const nr = rohInfo.rohwareNr;
      if (!planBlocks[nr]) {
        const rawArt = articlesItems[nr];
        planBlocks[nr] = { rohwareNr: nr, rohwareName: rohInfo.rohwareName, bestandKg: rawArt ? (rawArt.available || 0) : 0, fw: [] };
      }
      for (const [sku, s] of Object.entries(sales)) {
        const art = articlesItems[sku];
        const wKg = art ? (art.weightKg || 0) : 0;
        const bst = art ? (art.available || 0) : 0;
        planBlocks[nr].fw.push({ sku, title: s.title, bst, bestandKgEquiv: bst * wKg, kgPM: s.kg / months, totalKg: s.kg });
      }
    }
    // Pass 2 Excel: Artikel mit Bestand ohne Verkäufe (z.B. -9 Großgebinde)
    for (const [artNr, art] of Object.entries(articlesItems)) {
      if (!art.group || art.group === 'Rohstoffe') continue;
      const artPrefix = artNr.replace(/-\d+$/, '');
      const rohInfo = partsMap[artPrefix];
      if (!rohInfo) continue;
      const nr = rohInfo.rohwareNr;
      if (!planBlocks[nr]) {
        const rawArt = articlesItems[nr];
        planBlocks[nr] = { rohwareNr: nr, rohwareName: rohInfo.rohwareName, bestandKg: rawArt ? (rawArt.available || 0) : 0, fw: [] };
      }
      if (!planBlocks[nr].fw.some(f => f.sku === artNr) && (art.available || 0) > 0) {
        const wKg = art.weightKg || 0;
        planBlocks[nr].fw.push({ sku: artNr, title: art.name, bst: art.available, bestandKgEquiv: (art.available || 0) * wKg, kgPM: 0, totalKg: 0 });
      }
    }

    const planResult = Object.values(planBlocks).map(b => {
      const vkgPM = b.fw.reduce((s, f) => s + f.kgPM, 0);
      const fwKg  = b.fw.reduce((s, f) => s + f.bestandKgEquiv, 0);
      const totKg = b.bestandKg + fwKg;
      const rw    = vkgPM > 0 ? totKg / vkgPM : null;
      const zKg   = vkgPM * targetMonths;
      const best  = Math.max(0, zKg - b.bestandKg);  // Einkauf via Rohwarenbestand
      const st    = rw === null ? 'OK' : rw < targetMonths * 0.5 ? 'KRITISCH' : rw < targetMonths ? 'WARNUNG' : 'OK';
      b.fw.sort((a, c) => c.kgPM - a.kgPM);
      return { ...b, vkgPM, fwKg, totKg, rw, zKg, best, st };
    });
    const planStOrd = { KRITISCH: 0, WARNUNG: 1, OK: 2 };
    planResult.sort((a, b) => (planStOrd[a.st] - planStOrd[b.st]) || (b.vkgPM - a.vkgPM));

    const planHdr = ['Typ', 'Nr', 'Bezeichnung', 'Rohware Bestand KG', 'FW Bestand KG-Äquiv', 'Total Bestand KG', 'Ø KG/Monat', 'Reichweite (Mo.)', `Ziel-KG (${targetMonths} Mo.)`, 'Bestellempfehlung KG', 'Status'];
    const planRows = [planHdr];
    for (const b of planResult) {
      planRows.push(['ROHWARE', b.rohwareNr, b.rohwareName, +b.bestandKg.toFixed(2), +b.fwKg.toFixed(2), +b.totKg.toFixed(2), +b.vkgPM.toFixed(2), b.rw !== null ? +b.rw.toFixed(1) : 'n/a', +b.zKg.toFixed(2), +b.best.toFixed(2), b.st]);
      const totAll = b.fw.reduce((s, f) => s + f.totalKg, 0);
      for (const f of b.fw) {
        const anteil = totAll > 0 ? +(f.totalKg / totAll * 100).toFixed(1) : 0;
        planRows.push(['  Fertigware', f.sku, f.title, '', +f.bestandKgEquiv.toFixed(2), '', +f.kgPM.toFixed(2), '', '', '', anteil + '%']);
      }
    }
    if (!planResult.length) planRows.push(['', '→ Bitte zuerst Stücklisten hochladen', '', '', '', '', '', '', '', '', '']);

    const ws5 = xlsx.utils.aoa_to_sheet(planRows);
    ws5['!cols'] = [{wch:12},{wch:18},{wch:40},{wch:20},{wch:20},{wch:16},{wch:14},{wch:16},{wch:18},{wch:20},{wch:10}];
    xlsx.utils.book_append_sheet(wb, ws5, 'Planung');

    const buf = xlsx.write(wb, { type: 'buffer', bookType: 'xlsx' });
    const filename = `Forecast_${new Date().toISOString().slice(0,10)}.xlsx`;
    res.setHeader('Content-Disposition', `attachment; filename="${filename}"`);
    res.setHeader('Content-Type', 'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet');
    res.send(buf);
  } catch (e) {
    console.error(e);
    res.status(500).json({ error: e.message });
  }
});

// ─── Monatsinventur (Steuerberater, 5 Quellen-Uploads) ───────────────────────
// Berechnung in lib/inventur.js. Historie = letzter Stand je Stichtag (für Vormonatsvergleich),
// Läufe = jeder Generieren-Klick (Audit-Log), Reports = archivierte xlsx je Lauf.
const { buildInventur } = require('./lib/inventur');
const INVENTUR_HISTORY_FILE = path.join(DATA_DIR, 'inventur-historie.json');
const INVENTUR_RUNS_FILE    = path.join(DATA_DIR, 'inventur-laeufe.json');
const INVENTUR_REPORTS_DIR  = path.join(DATA_DIR, 'inventur-reports');
const INVENTUR_FILE_FIELDS  = ['main', 'transit', 'shipments', 'ledgerDetail', 'ledger'];

function loadInventurHistory() {
  try { return JSON.parse(fs.readFileSync(INVENTUR_HISTORY_FILE, 'utf8')); }
  catch {
    // Startwerte aus den Läufen vor Einbau ins Tool (Claude-Skill ingreo-monatsinventur)
    try { return JSON.parse(fs.readFileSync(path.join(__dirname, 'inventur-historie.seed.json'), 'utf8')); }
    catch { return {}; }
  }
}
function loadInventurRuns() {
  try { return JSON.parse(fs.readFileSync(INVENTUR_RUNS_FILE, 'utf8')); }
  catch { return []; }
}

app.post('/api/inventur/generate', upload.fields(INVENTUR_FILE_FIELDS.map(name => ({ name, maxCount: 1 }))), (req, res) => {
  try {
    const stichtag = String(req.body.stichtag || '');
    if (!/^\d{4}-\d{2}-\d{2}$/.test(stichtag)) return res.status(400).json({ error: 'Stichtag fehlt oder ungültig (YYYY-MM-DD)' });
    const missing = INVENTUR_FILE_FIELDS.filter(f => !req.files?.[f]?.[0]);
    if (missing.length) return res.status(400).json({ error: 'Dateien fehlen: ' + missing.join(', ') });
    const files = {};
    for (const f of INVENTUR_FILE_FIELDS) {
      const file = req.files[f][0];
      files[f] = { buffer: file.buffer, name: Buffer.from(file.originalname, 'latin1').toString('utf8') };
    }

    const historie = loadInventurHistory();
    const priorEntry = Object.entries(historie).filter(([d]) => d < stichtag).sort((a, b) => (a[0] < b[0] ? 1 : -1))[0];
    const prior = priorEntry ? { stichtag: priorEntry[0], gesamt: priorEntry[1].gesamt } : null;

    const { summary, buffer } = buildInventur(files, stichtag, prior);

    const runId = new Date().toISOString().replace(/[:.]/g, '-');
    const reportFile = `Inventur_${stichtag}_Suppstainable_${runId}.xlsx`;
    if (!fs.existsSync(INVENTUR_REPORTS_DIR)) fs.mkdirSync(INVENTUR_REPORTS_DIR, { recursive: true });
    fs.writeFileSync(path.join(INVENTUR_REPORTS_DIR, reportFile), buffer);

    historie[stichtag] = {
      hauptlager: summary.hauptlager, transitAmazon: summary.transitAmazon,
      unterwegsDhlDpd: summary.unterwegsDhlDpd, fbaSellable: summary.fbaSellable,
      gesamt: summary.gesamt, erstelltAm: new Date().toISOString(), reportFile,
    };
    fs.writeFileSync(INVENTUR_HISTORY_FILE, JSON.stringify(historie, null, 2));

    const runs = loadInventurRuns();
    runs.unshift({
      runId, timestamp: new Date().toISOString(), stichtag, reportFile,
      quellen: Object.fromEntries(INVENTUR_FILE_FIELDS.map(f => [f, files[f].name])),
      summary: { ...summary, unterwegsDetail: undefined },
    });
    fs.writeFileSync(INVENTUR_RUNS_FILE, JSON.stringify(runs, null, 2));

    res.json({ ...summary, runId, reportFile });
  } catch (err) {
    console.error('Inventur-Fehler:', err);
    res.status(400).json({ error: err.message });
  }
});

app.get('/api/inventur/runs', (req, res) => {
  res.json({ runs: loadInventurRuns(), historie: loadInventurHistory() });
});

app.get('/api/inventur/report/:file', (req, res) => {
  const file = path.basename(req.params.file); // kein Path-Traversal
  const full = path.join(INVENTUR_REPORTS_DIR, file);
  if (!/^Inventur_.*\.xlsx$/.test(file) || !fs.existsSync(full)) return res.status(404).send('Report nicht gefunden');
  const m = /^Inventur_(\d{4}-\d{2}-\d{2})_Suppstainable/.exec(file);
  res.download(full, m ? `Inventur_${m[1]}_Suppstainable.xlsx` : file);
});

// ─── Stücklisten (Parts) Upload ───────────────────────────────────────────────

const PARTS_FILE = path.join(DATA_DIR, 'parts-mapping.json');

function loadParts() {
  try { return JSON.parse(fs.readFileSync(PARTS_FILE, 'utf8')); }
  catch { return {}; }
}

app.post('/api/upload-parts', upload.single('file'), (req, res) => {
  try {
    if (!req.file) return res.status(400).json({ error: 'Keine Datei' });
    const { headers, rows } = parseMrpCsv(req.file.buffer);

    const iSku     = headers.indexOf('Artikelnummer');
    const iGroup   = headers.indexOf('Gruppenname');
    const iRohNr   = headers.indexOf('Artikelnr.');
    const iRohName = headers.indexOf('Artikelbezeichnung');

    if (iSku === -1 || iRohNr === -1) return res.status(400).json({ error: 'Unbekanntes Format' });

    // Für jeden Fertigware-Prefix (ERYTH-GR, FRUKT-PL, ...) die Rohware finden.
    // Quelle: jede aktive SKU mit Rohstoff-Eintrag (nicht -del).
    // Prefix = SKU ohne letzten -N Suffix (ERYTH-GR-5 → ERYTH-GR, ERYTH-GR-9 → ERYTH-GR)
    const mapping = {};
    for (const cols of rows) {
      if (cols[iGroup] !== 'Rohstoffe') continue;
      const sku = cols[iSku];
      if (!sku || sku.includes('-del')) continue;
      const prefix = sku.replace(/-\d+$/, '');
      if (!mapping[prefix]) {
        mapping[prefix] = {
          rohwareNr:   cols[iRohNr],
          rohwareName: cols[iRohName],
        };
      }
    }

    fs.writeFileSync(PARTS_FILE, JSON.stringify({ updatedAt: new Date().toISOString(), mapping }, null, 2));
    res.json({ ok: true, count: Object.keys(mapping).length });
  } catch (e) {
    console.error(e);
    res.status(500).json({ error: e.message });
  }
});


// ─── Planung (Rohware → Fertigware Cluster) ───────────────────────────────────
// Logik:
//   Rohwarenpool  = Rohware-Artikel (z.B. A00099) + alle -9 SKUs (25kg-Beutel)
//                 → können in kleinere Packungen umgewandelt werden
//                 → Einkauf läuft nur über Rohware-Artikelnummer
//   Fertigwarenbestand = -1 bis -5 + Bundles → fixiert, fließt nicht zurück
//   Bestellempfehlung  = max(0, Ziel-KG − Total aus Rohwarenpool)

app.get('/api/planung', async (req, res) => {
  try {
    const cfg = loadConfig();
    if (!cfg.shopifyDomain || !cfg.shopifyToken) throw new Error('Shopify nicht konfiguriert');

    const shopify      = new ShopifyClient(cfg.shopifyDomain, cfg.shopifyToken);
    const days         = parseInt(req.query.days) || cfg.forecastDays || 90;
    const targetMonths = cfg.targetMonths || 2;
    const months       = days / 30;

    const lineItems = await shopify.getLineItems(days);
    const partsData = loadParts();
    const partsMap  = partsData.mapping || {};
    const artData   = loadArticles();
    const artItems  = artData.items || {};

    // Hilfs-Funktion: ist eine SKU ein Großgebinde (-9)?
    const isGrossgebinde = sku => /\-9$/.test(sku);

    // Per-prefix Verkauf aggregieren
    const prefixSales = {};
    for (const item of lineItems) {
      const prefix = item.sku.replace(/-\d+$/, '');
      if (!prefixSales[prefix]) prefixSales[prefix] = {};
      if (!prefixSales[prefix][item.sku])
        prefixSales[prefix][item.sku] = { title: item.title, qty: 0, kg: 0 };
      prefixSales[prefix][item.sku].qty += item.qty;
      prefixSales[prefix][item.sku].kg  += item.kg;
    }

    // Rohware-Blöcke aufbauen (getrennt nach Rohwarenpool / Fertigware)
    const blocks = {};
    const initBlock = (nr, rohInfo) => {
      if (blocks[nr]) return;
      const rawArt = artItems[nr];
      blocks[nr] = {
        rohwareNr: nr, rohwareName: rohInfo.rohwareName,
        rohwareArtikel: { nr, name: rawArt ? rawArt.name : rohInfo.rohwareName, bestandKg: rawArt ? (rawArt.available || 0) : 0 },
        grossgebinde: [], fertigware: [],
      };
    };

    // Pass 1: Aus Shopify-Verkäufen
    for (const [prefix, rohInfo] of Object.entries(partsMap)) {
      const sales = prefixSales[prefix];
      if (!sales) continue;
      const nr = rohInfo.rohwareNr;
      initBlock(nr, rohInfo);
      for (const [sku, s] of Object.entries(sales)) {
        const art = artItems[sku];
        const wKg = art ? (art.weightKg || 0) : 0;
        const bst = art ? (art.available || 0) : 0;
        const entry = {
          sku, title: s.title, bestand: bst, weightKg: wKg,
          bestandKgEquiv:   +(bst * wKg).toFixed(2),
          verkaufProMonat:  +(s.qty / months).toFixed(2),
          kgProMonat:       +(s.kg  / months).toFixed(2),
          totalKg:          +s.kg.toFixed(2),
        };
        if (isGrossgebinde(sku)) blocks[nr].grossgebinde.push(entry);
        else                     blocks[nr].fertigware.push(entry);
      }
    }

    // Pass 2: Artikel ohne Verkäufe im Zeitraum (Bestand trotzdem mitzählen)
    for (const [artNr, art] of Object.entries(artItems)) {
      if (!art.group || art.group === 'Rohstoffe') continue;
      const artPrefix = artNr.replace(/-\d+$/, '');
      const rohInfo = partsMap[artPrefix];
      if (!rohInfo) continue;
      const nr = rohInfo.rohwareNr;
      initBlock(nr, rohInfo);
      const pool = isGrossgebinde(artNr) ? blocks[nr].grossgebinde : blocks[nr].fertigware;
      if (!pool.some(f => f.sku === artNr) && (art.available || 0) > 0) {
        const wKg = art.weightKg || 0;
        pool.push({ sku: artNr, title: art.name, bestand: art.available, weightKg: wKg,
          bestandKgEquiv: +((art.available || 0) * wKg).toFixed(2), verkaufProMonat: 0, kgProMonat: 0, totalKg: 0 });
      }
    }

    // Reichweite & Status berechnen (in Monaten)
    const result = [];
    for (const block of Object.values(blocks)) {
      const allSkus  = [...block.grossgebinde, ...block.fertigware];
      const vkgPM    = allSkus.reduce((s, f) => s + f.kgProMonat, 0);  // KG/Monat
      const ggKg     = block.grossgebinde.reduce((s, f) => s + f.bestandKgEquiv, 0);
      const poolKg   = block.rohwareArtikel.bestandKg + ggKg;
      const fwKg     = block.fertigware.reduce((s, f) => s + f.bestandKgEquiv, 0);
      const totKg    = poolKg + fwKg;
      const rw       = vkgPM > 0 ? +(totKg / vkgPM).toFixed(1) : null;  // Monate
      const zielKg   = +(vkgPM * targetMonths).toFixed(2);
      const best     = +(Math.max(0, zielKg - poolKg)).toFixed(2);  // Einkauf via Rohwarenpool
      const status   = rw === null ? 'ok'
        : rw < targetMonths * 0.5 ? 'kritisch'
        : rw < targetMonths       ? 'warn' : 'ok';

      const totKgAll = allSkus.reduce((s, f) => s + f.totalKg, 0);
      for (const f of allSkus)
        f.anteilProzent = totKgAll > 0 ? +(f.totalKg / totKgAll * 100).toFixed(1) : 0;
      block.grossgebinde.sort((a, b) => b.kgProMonat - a.kgProMonat);
      block.fertigware.sort((a, b) => b.kgProMonat - a.kgProMonat);

      result.push({
        rohwareNr: block.rohwareNr, rohwareName: block.rohwareName,
        rohwareArtikel: block.rohwareArtikel,
        grossgebinde: block.grossgebinde,
        rohwarenPoolKg: +poolKg.toFixed(2),
        fertigware: block.fertigware,
        fertigwarenBestandKg: +fwKg.toFixed(2),
        totalBestandKg: +totKg.toFixed(2),
        verbrauchKgProMonat: +vkgPM.toFixed(2),
        reichweiteMonate: rw,
        zielKg, bestellempfehlungKg: best, status,
      });
    }

    const stOrd = { kritisch: 0, warn: 1, ok: 2 };
    result.sort((a, b) => (stOrd[a.status] - stOrd[b.status]) || (b.verbrauchKgProMonat - a.verbrauchKgProMonat));

    res.json({
      period:      { days, months: +(days/30).toFixed(1), targetMonths },
      importDates: { articles: artData.updatedAt || null, parts: partsData.updatedAt || null },
      blocks:      result,
      summary: {
        total:    result.length,
        kritisch: result.filter(r => r.status === 'kritisch').length,
        warn:     result.filter(r => r.status === 'warn').length,
        ok:       result.filter(r => r.status === 'ok').length,
      },
    });
  } catch (e) {
    console.error(e);
    res.status(500).json({ error: e.message });
  }
});

// ─── SKU-Ziele (per-SKU Ziel-Monate Überschreibung) ──────────────────────────

const SKU_TARGETS_FILE = path.join(DATA_DIR, 'sku-targets.json');

function loadSkuTargets() {
  try {
    const raw = JSON.parse(fs.readFileSync(SKU_TARGETS_FILE, 'utf8'));
    // Migration: altes Format { "SKU": 2.5 } → neues { "SKU": { targetMonths: 2.5 } }
    const out = {};
    for (const [k, v] of Object.entries(raw)) {
      out[k] = typeof v === 'number' ? { targetMonths: v } : v;
    }
    return out;
  } catch { return {}; }
}

app.get('/api/sku-targets', (req, res) => res.json(loadSkuTargets()));

// field = 'targetMonths' | 'lieferzeitWochen' | 'purchasePrice'
app.post('/api/sku-targets', (req, res) => {
  const { nr, field, value } = req.body;
  if (!nr || !field) return res.status(400).json({ error: 'nr und field erforderlich' });
  const targets = loadSkuTargets();
  if (!targets[nr]) targets[nr] = {};
  if (value === null || value === '') {
    delete targets[nr][field];
    if (Object.keys(targets[nr]).length === 0) delete targets[nr];
  } else {
    targets[nr][field] = parseFloat(value);
  }
  fs.writeFileSync(SKU_TARGETS_FILE, JSON.stringify(targets, null, 2));
  res.json({ ok: true });
});

// ─── MRPeasy Import CSV ───────────────────────────────────────────────────────

// Schützt gegen CSV/Excel-Formel-Injection
function safeCsvStr(v) {
  const s = String(v);
  if (/^[=+\-@\t\r]/.test(s)) return `'${s}`;
  return s;
}

app.get('/api/export/csv', async (req, res) => {
  try {
    const cfg = loadConfig();
    if (!cfg.shopifyDomain || !cfg.shopifyToken) return res.status(400).json({ error: 'Shopify nicht konfiguriert' });

    const shopify        = new ShopifyClient(cfg.shopifyDomain, cfg.shopifyToken);
    const days           = parseInt(req.query.days) || cfg.forecastDays || 90;
    const globalTarget   = cfg.targetMonths || 2;
    const months         = days / 30;
    const lineItems      = await shopify.getLineItems(days);
    const skuTargets     = loadSkuTargets();

    const skuMap = {};
    for (const item of lineItems) {
      if (!skuMap[item.sku]) skuMap[item.sku] = { qty: 0 };
      skuMap[item.sku].qty += item.qty;
    }

    const rows = ['"Artikelnr.";"Mindestbestand"'];
    for (const [sku, s] of Object.entries(skuMap)) {
      const target      = skuTargets[sku] ?? globalTarget;
      const proposedMin = Math.ceil((s.qty / months) * target);
      rows.push(`"${safeCsvStr(sku)}";${proposedMin}`);
    }

    const csv = rows.join('\r\n');
    const filename = `MRPeasy_Import_${new Date().toISOString().slice(0,10)}.csv`;
    res.setHeader('Content-Disposition', `attachment; filename="${filename}"`);
    res.setHeader('Content-Type', 'text/csv; charset=utf-8');
    res.send('\uFEFF' + csv);
  } catch (e) {
    console.error(e);
    res.status(500).json({ error: e.message });
  }
});

// ─── Artikel-Übersicht ────────────────────────────────────────────────────────

app.get('/api/artikel', async (req, res) => {
  try {
    const cfg             = loadConfig();
    const days            = parseInt(req.query.days) || cfg.forecastDays || 90;
    const globalTarget    = cfg.targetMonths || 2;
    const globalLieferzeit = cfg.lieferzeitWochen || 2;
    const months          = days / 30;
    // Dieselben Zielreichweiten (Tage) wie im Wochenplan (Etappe 1/2) — hier
    // nur zur Anzeige/Bearbeitung im Artikel-Explorer, keine eigene Logik.
    const globalRohwareTargetDays = cfg.rohwareTargetDays || 42;
    const globalAnbruchTargetDays = cfg.anbruchTargetDays || 21;
    const globalFbmTargetDays     = cfg.fbmTargetDays     || 21;

    const artData    = loadArticles();
    const artItems   = artData.items || {};
    const skuTargets = loadSkuTargets();

    let salesBySku = {};
    if (cfg.shopifyDomain && cfg.shopifyToken) {
      const shopify   = new ShopifyClient(cfg.shopifyDomain, cfg.shopifyToken);
      const lineItems = await shopify.getLineItems(days);
      for (const item of lineItems) {
        if (!salesBySku[item.sku]) salesBySku[item.sku] = { qty: 0, kg: 0 };
        salesBySku[item.sku].qty += item.qty;
        salesBySku[item.sku].kg  += item.kg;
      }
    }

    const result = Object.values(artItems).map(art => {
      const artSku      = skuTargets[art.nr] || {};
      const s           = salesBySku[art.nr] || { qty: 0, kg: 0 };
      const isKg        = (art.unit || '').toLowerCase() === 'kg';
      const verbrauch   = isKg ? s.kg : s.qty;
      const verbrauchPM = verbrauch / months;
      const verbrauchPW = verbrauchPM / 4.33;
      const bestand     = art.available || 0;

      // Per-SKU Overrides oder Global-Default
      const target        = artSku.targetMonths     ?? globalTarget;
      const lieferzeit    = artSku.lieferzeitWochen ?? globalLieferzeit;
      const purchasePrice = artSku.purchasePrice    ?? null;

      // Reichweite
      const reichweiteMonate = verbrauchPM > 0 ? +(bestand / verbrauchPM).toFixed(1) : null;
      const reichweiteWochen = verbrauchPW > 0 ? +(bestand / verbrauchPW).toFixed(1) : null;

      // Stockout Risk: wie viele Wochen Puffer nach Lieferankunft
      const stockoutRisk = reichweiteWochen !== null ? +(reichweiteWochen - lieferzeit).toFixed(1) : null;

      // Slow Mover: Reichweite > 2× Ziel
      const slowMover = reichweiteMonate !== null && reichweiteMonate > 2 * target;

      // Gebundenes Kapital
      const gebundenesKapital = purchasePrice !== null ? +(bestand * purchasePrice).toFixed(2) : null;

      // Vorschlag Mindestbestand
      const vorschlag = Math.ceil(verbrauchPM * target);

      // Handlungsempfehlung (Priorität: Bestell-Dringlichkeit > Slow Mover > OK)
      let handlung;
      if (verbrauchPM === 0) {
        handlung = 'kein-bedarf';
      } else if (stockoutRisk !== null && stockoutRisk < 0) {
        handlung = 'jetzt-bestellen';  // Lager läuft vor Lieferung leer
      } else if (stockoutRisk !== null && stockoutRisk <= 1) {
        handlung = 'beobachten';       // weniger als 1 Woche Puffer
      } else if (slowMover) {
        handlung = 'ueberbestand';
      } else {
        handlung = 'ok';
      }

      // Status (für Farb-Logik Reichweite vs. Ziel)
      const status = reichweiteMonate === null ? 'kein-bedarf'
        : reichweiteMonate < target * 0.5 ? 'kritisch'
        : reichweiteMonate < target       ? 'warn'
        : 'ok';

      const isFertigware = (art.group || '') !== 'Rohstoffe';
      const beutelPW     = isFertigware ? +(s.qty / (days / 7)).toFixed(1) : null;
      const zuProduzieren = isFertigware && art.minQty > 0 && bestand < art.minQty
        ? Math.ceil(art.minQty - bestand) : 0;

      // Individuelle Zielreichweite (Tage) — gleicher Mechanismus wie im
      // Wochenplan (Etappe 1/2, Feld "targetDays"/"anbruchTargetDays" in
      // sku-targets.json), hier nur zur Anzeige/Bearbeitung im Artikel-
      // Explorer (Etappe 3). Rohstoffe haben zusätzlich die unabhängige
      // Anbruch-Zielreichweite (Eimer/Nachfüllsack).
      const globalTargetDays = isFertigware ? globalFbmTargetDays : globalRohwareTargetDays;
      const targetDays       = artSku.targetDays ?? globalTargetDays;
      const targetDaysCustom = artSku.targetDays !== undefined;
      const anbruchTargetDays       = !isFertigware ? (artSku.anbruchTargetDays ?? globalAnbruchTargetDays) : null;
      const anbruchTargetDaysCustom = !isFertigware ? artSku.anbruchTargetDays !== undefined : false;

      return {
        nr: art.nr, name: art.name, group: art.group || '',
        unit: art.unit || '', weightKg: art.weightKg || 0,
        bestand, available: art.available || 0, minQty: art.minQty || 0,
        verbrauchPM:       +verbrauchPM.toFixed(2),
        verbrauchKgPM:     +(s.kg / months).toFixed(2),
        beutelPW,
        zuProduzieren,
        reichweiteMonate,
        reichweiteWochen,
        stockoutRisk,
        slowMover,
        gebundenesKapital,
        targetMonths:      target,
        targetCustom:      artSku.targetMonths !== undefined,
        lieferzeitWochen:  lieferzeit,
        lieferzeitCustom:  artSku.lieferzeitWochen !== undefined,
        purchasePrice,
        targetDays, targetDaysCustom, globalTargetDays,
        anbruchTargetDays, anbruchTargetDaysCustom,
        isFertigware,
        vorschlag,
        deltaMin:  art.minQty > 0 ? vorschlag - art.minQty : null,
        unterMin:  art.minQty > 0 && bestand < art.minQty,
        hasSales:  verbrauch > 0,
        handlung,
        status,
      };
    });

    // Sortierung: jetzt-bestellen → beobachten → ok → ueberbestand → kein-bedarf
    const handlungOrder = { 'jetzt-bestellen': 0, 'beobachten': 1, 'ok': 2, 'ueberbestand': 3, 'kein-bedarf': 4 };
    result.sort((a, b) => (handlungOrder[a.handlung] ?? 5) - (handlungOrder[b.handlung] ?? 5));

    res.json({
      period:      { days, months: +months.toFixed(1), globalTarget, globalLieferzeit,
                     globalRohwareTargetDays, globalAnbruchTargetDays, globalFbmTargetDays },
      updatedAt:   artData.updatedAt || null,
      items:       result,
    });
  } catch (e) {
    console.error(e);
    res.status(500).json({ error: e.message });
  }
});

// ─── Update-Log ───────────────────────────────────────────────────────────────

app.get('/api/log', (req, res) => {
  res.json(loadLog());
});

// ─── Sellerboard FBA Lager Upload (XLSX) ─────────────────────────────────────

app.post('/api/upload-sellerboard-lager', upload.single('file'), (req, res) => {
  try {
    if (!req.file) return res.status(400).json({ error: 'Keine Datei' });
    const wb = xlsx.read(req.file.buffer, { type: 'buffer' });
    const sheet = wb.Sheets[wb.SheetNames[0]];
    const rows = xlsx.utils.sheet_to_json(sheet, { header: 1, defval: '' });
    if (rows.length < 2) return res.status(400).json({ error: 'Datei leer oder ungültig' });

    // Normalize headers: strip newlines/extra whitespace for fuzzy matching
    const normH = h => String(h).toLowerCase().replace(/[\n\r\s]+/g, ' ').trim();
    const headers = rows[0].map(h => normH(String(h)));
    const findCol = (...kws) => headers.findIndex(h => kws.every(kw => h.includes(kw.toLowerCase())));

    const iSku        = findCol('sku');
    const iAsin       = findCol('asin');
    const iTitle      = findCol('title');
    const iStock      = findCol('fba/fbm stock');
    const iReserved   = findCol('reserved');
    const iVelocity   = findCol('estimated', 'velocity');
    const iDaysLeft   = findCol('days', 'stock', 'left');
    const iRecommended = findCol('recommended', 'quantity', 'reorder');
    const iSentToFba  = findCol('sent', 'fba');
    const iShipIn     = findCol('recommended', 'ship-in');

    if (iSku === -1) return res.status(400).json({ error: 'SKU-Spalte nicht gefunden' });
    if (iStock === -1) return res.status(400).json({ error: 'FBA/FBM Stock-Spalte nicht gefunden' });

    const pf = parseNumberRobust;

    const items = {};
    for (let i = 1; i < rows.length; i++) {
      const row = rows[i];
      const sku = String(row[iSku] || '').trim();
      if (!sku || !sku.toUpperCase().endsWith('-FBA')) continue;
      items[sku] = {
        sku,
        asin:              String(row[iAsin]  || '').trim(),
        title:             String(row[iTitle] || '').trim().substring(0, 80),
        fbaStock:          pf(row[iStock]),
        fbaReserved:       iReserved >= 0 ? pf(row[iReserved]) : 0,
        velocity:          iVelocity    >= 0 ? pf(row[iVelocity])    : 0,
        daysLeft:          iDaysLeft    >= 0 ? pf(row[iDaysLeft])    : 0,
        recommendedReorder: iRecommended >= 0 ? pf(row[iRecommended]) : 0,
        sentToFba:         iSentToFba   >= 0 ? pf(row[iSentToFba])   : 0,
        recommendedShipIn: iShipIn      >= 0 ? pf(row[iShipIn])      : 0,
      };
    }

    fs.writeFileSync(FBA_STOCK_FILE, JSON.stringify({ updatedAt: new Date().toISOString(), items }, null, 2));
    appendStockHistorySnapshot('fba', Object.fromEntries(
      Object.entries(items).map(([sku, v]) => [sku, v.fbaStock])
    ));
    res.json({ ok: true, skuCount: Object.keys(items).length });
  } catch (e) {
    console.error(e);
    res.status(500).json({ error: e.message });
  }
});

// ─── Sellerboard Sendungen Upload (XLSX) ─────────────────────────────────────

app.post('/api/upload-sellerboard-shipments', upload.single('file'), (req, res) => {
  try {
    if (!req.file) return res.status(400).json({ error: 'Keine Datei' });
    const wb = xlsx.read(req.file.buffer, { type: 'buffer' });
    const sheet = wb.Sheets[wb.SheetNames[0]];
    const rows = xlsx.utils.sheet_to_json(sheet, { header: 1, defval: '' });
    if (rows.length < 2) return res.status(400).json({ error: 'Datei leer' });

    const normH = h => String(h).toLowerCase().replace(/[\n\r\s]+/g, ' ').trim();
    const headers = rows[0].map(h => normH(String(h)));
    const findCol = (...kws) => headers.findIndex(h => kws.every(kw => h.includes(kw)));

    const iShipId   = findCol('shipment id');
    const iProducts = findCol('products');
    const iShipped  = findCol('units shipped');
    const iReceived = headers.indexOf('units received'); // exact match — "% of units received" must not match
    const iStatus   = findCol('status');
    const iDate     = findCol('date');

    if (iShipId === -1 || iProducts === -1) return res.status(400).json({ error: 'Unbekanntes Shipments-Format' });

    const pf = parseNumberRobust;
    // Sellerboard exports Status as empty for most shipments — only skip explicitly closed ones
    const INACTIVE_STATUSES = ['CLOSED', 'CANCELLED', 'DELETED', 'ERROR'];

    const shipments = [];
    let current = null;

    for (let i = 1; i < rows.length; i++) {
      const row = rows[i];
      const shipId   = String(row[iShipId]   || '').trim();
      const products = String(row[iProducts] || '').trim();
      const status   = String(row[iStatus]   || '').trim().toUpperCase();

      if (shipId.startsWith('FBA')) {
        current = { shipmentId: shipId, status: status || '', date: String(row[iDate] || '').trim(), products: [] };
        shipments.push(current);
      }

      if (!current) continue;

      // Update status if found on a later row for same shipment
      if (!shipId && status && !current.status) current.status = status;
      if (!shipId && status && !INACTIVE_STATUSES.includes(status)) current.status = status;

      // Product line: "Title/ASIN/SKU" — SKU is after the last "/"
      if (products.includes('/')) {
        const parts = products.split('/');
        const sku = parts[parts.length - 1].trim();
        if (sku && sku.length > 3 && !sku.startsWith('Selected')) {
          current.products.push({ sku, shipped: iShipped >= 0 ? pf(row[iShipped]) : 0, received: iReceived >= 0 ? pf(row[iReceived]) : 0 });
        }
      }
    }

    // Build per-SKU inTransit index — skip only explicitly closed/cancelled shipments
    const inTransit = {};
    for (const s of shipments) {
      if (INACTIVE_STATUSES.includes(s.status)) continue;
      for (const p of s.products) {
        if (!inTransit[p.sku]) inTransit[p.sku] = { shipped: 0, received: 0 };
        inTransit[p.sku].shipped  += p.shipped;
        inTransit[p.sku].received += p.received;
      }
    }

    fs.writeFileSync(FBA_SHIPMENTS_FILE, JSON.stringify({ updatedAt: new Date().toISOString(), shipments, inTransit }, null, 2));
    res.json({ ok: true, shipmentCount: shipments.length });
  } catch (e) {
    console.error(e);
    res.status(500).json({ error: e.message });
  }
});

// ─── Bestellungen (Purchase Orders) Upload ───────────────────────────────────
// Importiert offene Einkaufsbestellungen aus MRPeasy CSV.
// Relevante Zeilen: Status (erste Spalte) = "Bestellt", "Neue Bestellung" oder
// "Verschickt" → alles was noch nicht angekommen ist, zählt als im Zulauf.
// "Empfangen" (bereits im Lager, siehe stock_lots) und alle unbekannten
// Stati werden ignoriert. Menge = kg (ERP speichert Rohware in kg).

const OFFENE_PO_STATI = new Set(['Bestellt', 'Neue Bestellung', 'Verschickt']);
// Zeilenstatus (zweite "Status"-Spalte): bereits empfangene Zeilen eines noch
// offenen (teilempfangenen) PO sind Lagerbestand, kein Zulauf (18.12.2026).
const istZeileEmpfangen = s => (s || '').trim() === 'Empfangen';

// Erw. Lieferdatum als "DD.MM.YYYY" — Parsing für Überfälligkeits-Check
function parseDeDate(s) {
  const m = /^(\d{1,2})\.(\d{1,2})\.(\d{4})/.exec((s || '').trim());
  if (!m) return null;
  const d = new Date(+m[3], +m[2] - 1, +m[1]);
  return isNaN(d.getTime()) ? null : d;
}

// Charge abgelaufen? Kein erfasstes Verfallsdatum gilt konservativ als nicht
// abgelaufen (fehlender Wert ≠ abgelaufen) — von Buyback UND Wochenplanung
// genutzt, damit "abgelaufen" überall dieselbe Definition hat.
function isLotExpired(l, today) {
  const exp = parseDeDate(l.verfallsdatum);
  return !!(exp && exp < today);
}

// Gesperrte Charge? Erkennt sowohl den eigenen Standort "Quarantänelager /
// Sperrlage" als auch einen Sperr-Lagerort innerhalb von Main site (z.B.
// "Sperrlager Rohware" — reale MRPeasy-Struktur, siehe Lagerplatz-Check vom
// 28.11.2026). Bewusst eine Teilstring-Prüfung statt fester Namensliste,
// damit ein weiterer Sperr-/Quarantäne-Lagerort nicht im Code nachgepflegt
// werden muss.
function isLotBlocked(l) {
  const where = ((l.standort || '') + ' ' + (l.lagerort || '')).toLowerCase();
  return where.includes('sperr') || where.includes('quarantän');
}

// Chargenstatus (MRPeasy-Chargenexport, Spalte "Status", vollständige
// Werteliste aus dem Status-Dropdown des Chargenformulars, Stand
// 16.12.2026): "Empfangen" ist der einzige Status, der sicher bestätigten,
// physisch vorhandenen und verwendbaren Bestand bedeutet. Alle anderen
// bekannten Werte sind NICHT verwendbar und werden ausgeschlossen:
// "Geplant" (erwarteter Output einer offenen Bestellung ODER eines offenen
// Fertigungsauftrags — "Quelle" zeigt PO- oder MO-Nummer — physisch noch
// nichts eingegangen/produziert; Fund beim ersten produktiven Wochenlauf,
// David-Vorgabe 16.12.2026: Vitamin C, Fruktose, Glycin u.a. dadurch
// fälschlich als sofort produzierbar gezeigt), "Angefordert" (noch früherer
// Stand als "Geplant", erst recht nicht physisch da), "Abgebrochen"
// (stornierte Charge) sowie die RMA-Zwischenstufen "RMA wartet auf die
// Qualitätsprüfung"/"RMA wartet auf Reparatur"/"RMA versandfertig" (Ware ist
// im Retouren-Prozess, nicht frei verwendbar) und — bewusste, vorsichtige
// Einstufung, siehe Rückmeldung an David — auch "RMA zurückgegeben" (ob
// physisch zurück ≠ automatisch wieder verkaufsfähig ohne Qualitätsprüfung).
// Fehlender/unbekannter Statuswert (z.B. älterer Export ohne Status-Spalte,
// oder ein hier noch nicht erfasster MRPeasy-Wert) wird bewusst NICHT
// ausgeschlossen (fail-open): sonst würde ein fehlendes Status-Feld den
// gesamten Bestand fälschlich auf 0 setzen — ein schlimmerer Fehler als der
// ursprüngliche. Die erwartete Menge der "Geplant"/"Angefordert"-Fälle wird
// bereits korrekt und separat als erwartete Produktionsmenge über den
// Fertigungsauftrags-Import geführt (moOpenQtyGeneralOf/moOpenQtyCoOf) bzw.
// als Einkaufs-Zulauf (einkauf.incomingKg) — ohne diesen Ausschluss zählte
// sie zusätzlich als physischer Bestand, also doppelt.
const UNCONFIRMED_LOT_STATUSES = new Set([
  'geplant', 'angefordert', 'abgebrochen',
  'rma wartet auf die qualitätsprüfung', 'rma wartet auf reparatur',
  'rma versandfertig', 'rma zurückgegeben',
]);
function isLotPlanned(l) {
  return UNCONFIRMED_LOT_STATUSES.has((l.status || '').trim().toLowerCase());
}

// Fehlender ODER nicht erkannter Statuswert (David-Vorgabe 16.12.2026,
// zweite Rückmeldung: kein "fail-open" mehr — ein alter Export ohne
// Status-Spalte, oder ein hier noch nicht erfasster MRPeasy-Statuswert,
// darf NICHT stillschweigend als physisch verfügbar durchgehen, sondern
// muss die Wochenproduktionsfreigabe blockieren und sichtbar gewarnt
// werden). "Empfangen" ist weiterhin der einzige sicher bestätigte Status;
// alle UNCONFIRMED_LOT_STATUSES sind sicher NICHT verwendbar (isLotPlanned);
// alles andere (leer oder unbekannt) landet hier und wird separat als
// Warnung ausgewiesen statt kommentarlos ausgeschlossen zu werden.
function isLotStatusUnknown(l) {
  const st = (l.status || '').trim().toLowerCase();
  return st !== 'empfangen' && !UNCONFIRMED_LOT_STATUSES.has(st);
}

// Pro SKU die abgelaufene, die gesperrte, die nicht bestätigte (isLotPlanned)
// UND die Menge mit fehlendem/unbekanntem Status (isLotStatusUnknown) aus
// dem Chargen-Import (stock-lots.json), analog zum Stock-Import
// (/api/upload-stock): "Amazon FBA" wird komplett ignoriert (keine
// Chargen-Sicht bei Amazon möglich, Sellerboard liefert keine MHD-Daten),
// alles andere (Main site, "Transit Amazon" falls doch noch im Export,
// Lagerorte etc.) zählt als Main-Bestand. Gesperrte Chargen (isLotBlocked)
// sind separat ausgewiesen, weil sie nicht abgelaufen sein müssen
// (David-Vorgabe 28.11.2026: gesperrte Bestände dürfen nicht automatisch
// reserviert/verplant werden). Eine nicht bestätigte oder statusunbekannte
// Charge wird VOR den anderen beiden Prüfungen aussortiert — nur eine
// Charge mit Status "Empfangen" durchläuft überhaupt noch die Verfalls-/
// Sperrlager-Prüfung.
function computeExpiredStockMaps() {
  const lots  = (loadStockLots().lots) || {};
  const today = new Date(); today.setHours(0, 0, 0, 0);
  const main = {};
  const blocked = {};
  const planned = {};
  const unknown = {};
  for (const [sku, lotArr] of Object.entries(lots)) {
    for (const l of lotArr) {
      if (l.standort === 'Amazon FBA') continue;
      if (isLotPlanned(l)) {
        planned[sku] = (planned[sku] || 0) + (l.verfuegbar || 0);
        continue;
      }
      if (isLotStatusUnknown(l)) {
        unknown[sku] = (unknown[sku] || 0) + (l.verfuegbar || 0);
        continue;
      }
      if (isLotBlocked(l) && !isLotExpired(l, today)) {
        blocked[sku] = (blocked[sku] || 0) + (l.verfuegbar || 0);
        continue;
      }
      if (!isLotExpired(l, today)) continue;
      main[sku] = (main[sku] || 0) + (l.verfuegbar || 0);
    }
  }
  return { main, blocked, planned, unknown };
}

// Zentrale, von jeder Verbrauchsstelle (Wochenplanung UND die älteren
// Einzelansichten FBA-Planung/Aktive Artikel/Lagerbestand) gemeinsam
// genutzte Bereinigung des MRPeasy-"Verfügbar"-Werts um abgelaufene,
// gesperrte, geplante (noch nicht physisch vorhandene) UND statusunbekannte
// Mengen. Kein Floor bei 0: ein negativer Rest ist ein echtes, bereits
// bestätigtes Bedarfssignal (offener, ungedeckter Kundenauftrag) und darf
// nicht verloren gehen — jede Verwendungsstelle klemmt ihr eigenes
// Endergebnis (rawNeed, buyKg, sendableNow, …) ohnehin schon selbst auf 0.
function excludedStockOf(expiredStock, sku) {
  return (expiredStock.main[sku] || 0) + (expiredStock.blocked[sku] || 0)
    + (expiredStock.planned[sku] || 0) + (expiredStock.unknown[sku] || 0);
}

// Sichtbare Warnliste für fehlenden/unbekannten Chargenstatus (David-Vorgabe
// 16.12.2026): statt den Bestand nur still auszuschließen, wird hier ein
// eindeutiger Hinweis für die Wochenproduktionsfreigabe zusammengestellt —
// sowohl pro betroffener Charge als auch, besonders wichtig, als ein einziger
// klarer Treffer, wenn im Chargen-Export die Status-Spalte komplett fehlt
// (iStatus === -1 beim Upload, siehe /api/upload-stock-lots) — DAS ist der
// häufigste praktische Fall (alter Export-Typ) und verdient einen eigenen,
// nicht in hunderten Einzelzeilen untergehenden Hinweis.
function collectStatusWarnings() {
  const stockLotsData = loadStockLots();
  const lots = stockLotsData.lots || {};
  const perLot = [];
  for (const [sku, lotArr] of Object.entries(lots)) {
    for (const l of lotArr) {
      if (l.standort === 'Amazon FBA') continue;
      if (isLotStatusUnknown(l)) {
        perLot.push({ sku, charge: l.charge || '', verfuegbar: l.verfuegbar || 0, status: l.status || '(leer)' });
      }
    }
  }
  return {
    statusSpalteFehltKomplett: !!stockLotsData.statusColumnMissing,
    anzahlChargenMitUnbekanntemStatus: perLot.length,
    chargen: perLot,
    hinweis: perLot.length > 0
      ? (stockLotsData.statusColumnMissing
          ? `Der zuletzt hochgeladene Chargen-Export enthält keine Status-Spalte — alle ${perLot.length} Chargen-Mengen wurden sicherheitshalber NICHT als verfügbar gezählt. Bitte aktuellen MRPeasy-Chargen-Export (mit Status-Spalte) erneut hochladen.`
          : `${perLot.length} Charge(n) mit fehlendem/unbekanntem Status gefunden und sicherheitshalber NICHT als verfügbar gezählt. Bitte Chargenstatus in MRPeasy prüfen.`)
      : null,
  };
}

app.post('/api/upload-purchase-orders', upload.single('file'), (req, res) => {
  try {
    if (!req.file) return res.status(400).json({ error: 'Keine Datei' });
    const text = req.file.buffer.toString('utf8').replace(/^﻿/, '');
    // parseCsvRobust statt Zeilen-Split: an einem echten Export verifiziert
    // (27.11.2026, purchase_orders_20261127.csv) — 30 von 396 Zeilen hatten
    // durch eingebettete Zeilenumbrüche in Feldern falsch zugeordnete Spalten.
    const rows = parseCsvRobust(text);
    if (!rows.length) return res.status(400).json({ error: 'Leere Datei' });

    const headers = rows[0];
    const idx = name => headers.indexOf(name);

    const iNr       = idx('Nummer');
    const iSku      = idx('Artikelnr.');
    const iName     = idx('Artikelbezeichnung');
    const iMenge    = idx('Menge');
    const iLiefdat  = idx('Erw. Lieferdatum');
    const iLieferant = idx('Lieferant');
    // Zwei "Status"-Spalten — erste ist der Bestellstatus (PO), letzte der
    // Zeilenstatus (Angefordert/Geplant/Empfangen; am echten Export geprüft
    // 18.12.2026). Teilempfangene POs bleiben "Bestellt", ihre empfangenen
    // Zeilen stehen aber schon im Lager → Zeilenstatus "Empfangen" überspringen.
    const iStatus      = headers.indexOf('Status');
    const iZeilenStatus = headers.lastIndexOf('Status');

    if (iSku === -1 || iMenge === -1) return res.status(400).json({ error: 'Unbekanntes Format' });

    // Menge steht in der Maßeinheit des bestellten Artikels: bei Rohstoffen (AXY)
    // ist das kg, bei den -9-Gebinden (seit Umstieg auf Direkteinkauf) ist es
    // "Stk." — dort muss mit dem Gebindegewicht (weightKg) auf kg umgerechnet
    // werden, sonst würde z.B. "2 Gebinde" als "2 kg" statt 50 kg gezählt.
    const artItems = (loadArticles().items) || {};
    const pf  = parseNumberRobust;
    const today = new Date(); today.setHours(0, 0, 0, 0);
    const incoming = {}; // Artikelnr. (AXY oder -9-SKU) → { sku, name, totalKg, lieferant, orders[] }

    for (let i = 1; i < rows.length; i++) {
      const cols   = rows[i];
      const status = iStatus >= 0 ? cols[iStatus] : '';
      if (!OFFENE_PO_STATI.has(status)) continue;
      if (iZeilenStatus > iStatus && istZeileEmpfangen(cols[iZeilenStatus])) continue;

      const sku      = cols[iSku];
      const mengeRaw = pf(cols[iMenge]);
      const art      = artItems[sku];
      const isKgUnit = art ? (art.unit || '').toLowerCase() === 'kg' : true; // Fallback: unbekannter Artikel → wie bisher als kg behandeln
      const menge    = isKgUnit ? mengeRaw : mengeRaw * (art.weightKg || 1);
      if (!sku || menge <= 0) continue;

      const liefdat  = iLiefdat >= 0 ? cols[iLiefdat] : '';
      const liefDate = parseDeDate(liefdat);
      const overdue  = liefDate !== null && liefDate < today;

      if (!incoming[sku]) incoming[sku] = {
        sku, name: cols[iName] || '',
        lieferant: iLieferant >= 0 ? cols[iLieferant] : '',
        totalKg: 0, orders: [], hasOverdue: false,
      };
      incoming[sku].totalKg += menge;
      if (overdue) incoming[sku].hasOverdue = true;
      incoming[sku].orders.push({
        poNr:    cols[iNr] || '',
        menge,
        mengeOriginal: mengeRaw,
        einheitOriginal: art ? (art.unit || '') : '',
        status,
        liefdat,
        overdue,
      });
    }

    fs.writeFileSync(PO_FILE, JSON.stringify({ updatedAt: new Date().toISOString(), incoming }, null, 2));
    res.json({ ok: true, inTransitCount: Object.keys(incoming).length });
  } catch (e) {
    console.error(e);
    res.status(500).json({ error: e.message });
  }
});

app.get('/api/purchase-orders', (req, res) => res.json(loadPurchaseOrders()));

// ─── Fertigungsaufträge (Production Orders) Upload ───────────────────────────
// Offene, noch nicht fertige MOs aus MRPeasy (/production/orders/list-csv).
// Zweck: 1) verhindert, dass ein erneuter Wochenlauf bereits geplante Mengen
// doppelt vorschlägt (rawNeed wird um offeneMoQty reduziert); 2) der Rohware-
// Ertrag offener Demontage-MOs zählt wie eine offene Bestellung im Pool;
// 3) MOs mit Kundenauftrags-Bezug bekommen Priorität 1 im Produktionsbacklog.
// Spalte heißt "Kundenaufträge" (Plural) — an einem echten Export verifiziert
// (27.11.2026). Nutzt parseCsvRobust (oben, gemeinsam mit parseMrpCsv) statt
// eines einfachen Zeilen-Split, da dieser Export Felder mit eingebetteten
// Zeilenumbrüchen hat (z.B. "Zugewiesen an") — ein einfacher Split hätte über
// 60 % der Datensätze zerrissen (getestet).
app.post('/api/upload-production-orders', upload.single('file'), (req, res) => {
  try {
    if (!req.file) return res.status(400).json({ error: 'Keine Datei' });
    const text = req.file.buffer.toString('utf8').replace(/^﻿/, '');
    const rows = parseCsvRobust(text);
    if (!rows.length) return res.status(400).json({ error: 'Leere Datei' });

    const headers = rows[0];
    const idx = name => headers.indexOf(name);

    const iNr       = idx('Nummer');
    const iSku      = idx('Artikelnr.');
    const iMenge    = idx('Menge');
    const iStatus   = idx('Status');
    const iCo       = idx('Kundenaufträge');

    if (iSku === -1 || iMenge === -1) return res.status(400).json({ error: 'Unbekanntes Format – Artikelnr. oder Menge nicht gefunden' });

    const pf = parseNumberRobust;
    const open = {}; // Artikelnr. → { qty, orders: [{moNr, menge, status, co}] }

    for (let i = 1; i < rows.length; i++) {
      const cols   = rows[i];
      const status = iStatus >= 0 ? cols[iStatus] : '';
      if (status === 'Fertig') continue; // nur offene MOs zählen

      const sku   = cols[iSku];
      const menge = pf(cols[iMenge]);
      if (!sku || menge <= 0) continue;

      const co = iCo >= 0 ? (cols[iCo] || '') : '';
      if (!open[sku]) open[sku] = { sku, qty: 0, orders: [] };
      open[sku].qty += menge;
      open[sku].orders.push({ moNr: cols[iNr] || '', menge, status, co });
    }

    fs.writeFileSync(MO_FILE, JSON.stringify({ updatedAt: new Date().toISOString(), open }, null, 2));
    res.json({ ok: true, skuCount: Object.keys(open).length });
  } catch (e) {
    console.error(e);
    res.status(500).json({ error: e.message });
  }
});

app.get('/api/production-orders', (req, res) => res.json(loadProductionOrders()));

// ─── Sync-Status (Datenimport-Übersicht für die Sync-Ansicht) ────────────────
// Ein Endpunkt, der für jede Importquelle Zeitstempel + Kurzstatistik liefert,
// statt dass das Frontend 6-7 einzelne GETs zusammensuchen muss.
app.get('/api/sync-status', (req, res) => {
  const artData      = loadArticles();
  const partsData    = loadParts();
  const stockData    = loadStock();
  const lotsData     = loadStockLots();
  const poData       = loadPurchaseOrders();
  const moData       = loadProductionOrders();
  const fbaStockData = loadFbaStock();
  const fbaShipData  = loadFbaShipments();

  const lotCount = Object.values(lotsData.lots || {}).reduce((s, arr) => s + arr.length, 0);
  // "Lagerbestand & Chargen" kommt aus derselben Quelldatei, aber zwei getrennten
  // Importen (stock.json aggregiert, stock-lots.json chargenscharf) — als eine
  // Karte im UI, daher der jüngere der beiden Zeitstempel.
  const stockUpdatedAt = [stockData.updatedAt, lotsData.updatedAt].filter(Boolean).sort().pop() || null;

  res.json({
    sources: [
      { key: 'articles', updatedAt: artData.updatedAt || null,
        stat: `${Object.keys(artData.items || {}).length} Artikel` },
      { key: 'parts', updatedAt: partsData.updatedAt || null,
        stat: `${Object.keys(partsData.mapping || {}).length} Rohware-Mappings` },
      { key: 'stock', updatedAt: stockUpdatedAt,
        stat: `${Object.keys(stockData.items || {}).length} SKUs · ${lotCount} Chargen` },
      { key: 'purchaseOrders', updatedAt: poData.updatedAt || null,
        stat: `${Object.keys(poData.incoming || {}).length} offene Positionen` },
      { key: 'productionOrders', updatedAt: moData.updatedAt || null,
        stat: `${Object.keys(moData.open || {}).length} offene MOs` },
      { key: 'fbaStock', updatedAt: fbaStockData.updatedAt || null,
        stat: `${Object.keys(fbaStockData.items || {}).length} FBA-SKUs` },
      { key: 'fbaShipments', updatedAt: fbaShipData.updatedAt || null,
        stat: `${(fbaShipData.shipments || []).length} Sendungen` },
    ],
  });
});

// ─── Buyback (Überreichweite → Rückverkauf an Lieferant) ──────────────────────
// Kandidaten: Rohware-Pool (lose Rohware + -9 Gebinde, siehe Wochenplanung) mit
// mehr als BUYBACK_MIN_MONTHS Monaten Reichweite bei echter Verkaufsgeschwindig-
// keit — bewusst NICHT die Ziel-Lücken-Reichweite aus der Wochenplanung, die bei
// übervollem Pool auf null/null läuft und Überbestand gerade dort unsichtbar
// macht, wo er am größten ist. Nur Chargen, die laut Lot-Import nachweislich von
// ACT (Atlantic Chemicals Trading) stammen, da nur dorthin ein Rückverkauf geht.
// Schutz gegen Doppelverplanung (seit 28.11.2026): eine Familie, die die aktuelle
// Wochenplanung selbst für Produktion/Demontage braucht, wird hier komplett
// ausgeschlossen — unabhängig von der eigenen (bewusst anderen) Reichweiten-
// Definition oben. "Eigenbedarf/geplante Produktion schützen" hat Vorrang vor
// der Überreichweiten-Erkennung.
const BUYBACK_MIN_MONTHS  = 3;
const ACT_LIEFERANT_MATCH = /atlantic chemicals/i;

function buildBuybackExcludedFamilies(planData) {
  const excluded = new Set();
  for (const p of planData.produktionsbacklog || []) {
    if (p.neuAnzulegenStk > 0) excluded.add(p.familyKey);
  }
  for (const f of planData.families || []) {
    if ((f.einkauf?.demontageSaecke || 0) > 0) excluded.add(f.familyKey);
    if ((f.einkauf?.fertigwareDemontage || []).length > 0) excluded.add(f.familyKey);
  }
  return excluded;
}

async function buildBuybackData(reqDays, excludeFamilies) {
  const cfg    = loadConfig();
  const days   = reqDays || cfg.forecastDays || 90;
  const months = days / 30;
  const excluded = excludeFamilies || new Set();
  const excludedFamiliesHit = [];

  const partsData = loadParts();
  const partsMap  = partsData.mapping || {};
  const artData   = loadArticles();
  const artItems  = artData.items || {};
  const lotsData  = loadStockLots();
  const lots      = lotsData.lots || {};

  let lineItems = [];
  if (cfg.shopifyDomain && cfg.shopifyToken) {
    try {
      const shopify = new ShopifyClient(cfg.shopifyDomain, cfg.shopifyToken);
      lineItems = await shopify.getLineItems(days);
    } catch { /* graceful degradation: kein Shopify → velocity = 0 */ }
  }

  // Gesamtverbrauch (kg/Monat) pro Rohware-Familie über alle verkauften
  // Packungsgrößen hinweg — das ist die reale Abbau-Geschwindigkeit des Pools.
  const kgPerPrefix = {};
  for (const item of lineItems) {
    const prefix = item.sku.replace(/-\d+$/, '');
    kgPerPrefix[prefix] = (kgPerPrefix[prefix] || 0) + (item.kg || 0);
  }

  const lotsFor = (sku) => (lots[sku] || []).map(l => ({ ...l, sku }));
  const actLotsFor = (sku) => lotsFor(sku).filter(l => ACT_LIEFERANT_MATCH.test(l.lieferant || ''));

  // Abgelaufene UND gesperrte Chargen sind nicht rückgabefähig — zählen nicht
  // mehr in die Buyback-Menge (isLotExpired/isLotBlocked: gemeinsame
  // Definition mit der Wochenplanung, David-Vorgabe 28.11.2026: gesperrte
  // Ware darf nirgends automatisch verplant werden — Buyback eingeschlossen).
  const today = new Date(); today.setHours(0, 0, 0, 0);
  // Nicht bestätigte Chargenstatus (Geplant/Angefordert/Abgebrochen/RMA)
  // ebenfalls nicht rückgabefähig — physisch nicht da bzw. nicht
  // verwendbar (David-Vorgabe 16.12.2026, dieselbe zentrale
  // Chargenstatus-Prüfung wie überall sonst).
  const isLotValid = (l) => !isLotExpired(l, today) && !isLotBlocked(l) && !isLotPlanned(l);
  const expiredStock = computeExpiredStockMaps();

  const candidates = [];
  for (const [prefix, rohInfo] of Object.entries(partsMap)) {
    const nr       = rohInfo.rohwareNr;
    const rawArt   = artItems[nr];
    const rawKg    = (rawArt ? (rawArt.available || 0) : 0) - excludedStockOf(expiredStock, nr);
    const sack9Sku = prefix + '-9';
    const sack9Art = artItems[sack9Sku];
    const sackKg   = sack9Art ? (sack9Art.weightKg || 25) : 25;
    const pool9Stk = (sack9Art ? (sack9Art.available || 0) : 0) - excludedStockOf(expiredStock, sack9Sku);
    const poolKg   = rawKg + pool9Stk * sackKg;
    if (poolKg <= 0) continue;
    if (excluded.has(prefix)) { excludedFamiliesHit.push(prefix); continue; }

    const vkgPM = months > 0 ? (kgPerPrefix[prefix] || 0) / months : 0;
    const reichweiteMonate = vkgPM > 0 ? +(poolKg / vkgPM).toFixed(1) : null;
    const isUeberreichweite = reichweiteMonate === null || reichweiteMonate > BUYBACK_MIN_MONTHS;
    if (!isUeberreichweite) continue;

    // Rückgabefähigkeit: entweder wird die Rohware-Artikelnummer ODER die -9-SKU
    // laut MRPeasy-Stammdaten grundsätzlich bei ACT geführt (seit dem Umstieg auf
    // Direkteinkauf der -9-SKU kann der Lieferant dort statt am AXY-Artikel
    // gepflegt sein) — oder ersatzweise, falls beide Stammdatenfelder leer sind,
    // trägt wenigstens eine einzelne Charge nachweislich ACT als Lieferant.
    const artSupplierIsAct = (rawArt   && ACT_LIEFERANT_MATCH.test(rawArt.lieferant   || ''))
                           || (sack9Art && ACT_LIEFERANT_MATCH.test(sack9Art.lieferant || ''));
    let relevantLots, actKg, matchedVia, expiredKg = 0;
    if (artSupplierIsAct) {
      const allLots = [...lotsFor(nr), ...lotsFor(sack9Sku)];
      if (allLots.length === 0) {
        // Keine Chargen-Daten für diese SKU erfasst — kann nicht nach MHD
        // gefiltert werden, vertraut wie bisher dem Artikel-Gesamtbestand.
        relevantLots = allLots;
        actKg        = poolKg;
      } else {
        relevantLots = allLots.filter(isLotValid);
        actKg        = relevantLots.reduce((s, l) => s + l.verfuegbar * (l.sku === sack9Sku ? sackKg : 1), 0);
        expiredKg    = allLots.filter(l => !isLotValid(l))
          .reduce((s, l) => s + l.verfuegbar * (l.sku === sack9Sku ? sackKg : 1), 0);
      }
      matchedVia = 'artikel';
    } else {
      const allActLots = [...actLotsFor(nr), ...actLotsFor(sack9Sku)];
      relevantLots = allActLots.filter(isLotValid);
      // Verfügbar (nicht "Auf Lager") — ein Teil der Charge kann bereits für
      // einen laufenden Fertigungsauftrag reserviert ("Gebucht") sein und ist
      // dann nicht frei rückgabefähig.
      actKg      = relevantLots.reduce((s, l) => s + l.verfuegbar * (l.sku === sack9Sku ? sackKg : 1), 0);
      expiredKg  = allActLots.filter(l => !isLotValid(l))
        .reduce((s, l) => s + l.verfuegbar * (l.sku === sack9Sku ? sackKg : 1), 0);
      matchedVia = 'charge';
    }
    if (actKg <= 0) continue; // nichts Rückgabefähiges übrig (z.B. alle Chargen abgelaufen)

    const expiries = relevantLots.map(l => parseDeDate(l.verfallsdatum)).filter(Boolean);
    const earliestExpiry = expiries.length ? new Date(Math.min(...expiries.map(d => d.getTime()))) : null;
    const mhdMonateRest = earliestExpiry ? +((earliestExpiry - today) / (1000 * 60 * 60 * 24 * 30)).toFixed(1) : null;

    candidates.push({
      familyKey:    prefix,
      rohwareNr:    nr,
      rohwareName:  rohInfo.rohwareName,
      sack9Sku,
      poolKg:       +poolKg.toFixed(1),
      actKg:        +actKg.toFixed(1),
      expiredKg:    +expiredKg.toFixed(1),
      matchedVia,
      verbrauchKgProMonat: +vkgPM.toFixed(1),
      reichweiteMonate,
      earliestExpiry: earliestExpiry ? earliestExpiry.toISOString().slice(0, 10) : null,
      mhdMonateRest,
      lots: relevantLots.map(l => ({
        sku: l.sku, charge: l.charge, aufLager: l.aufLager, verfuegbar: l.verfuegbar,
        verfallsdatum: l.verfallsdatum, actMatchingId: l.actMatchingId,
        lieferant: l.lieferant,
      })),
    });
  }

  // Größtes Überangebot zuerst (unbegrenzte Reichweite = null → ans Ende der
  // "unendlich"-Gruppe, aber vor allem anderen, da absolut totes Inventar).
  candidates.sort((a, b) => (b.reichweiteMonate ?? Infinity) - (a.reichweiteMonate ?? Infinity));

  return {
    period: { days, months: +months.toFixed(1), minMonths: BUYBACK_MIN_MONTHS },
    updatedAt: {
      articles: artData.updatedAt || null,
      parts:    partsData.updatedAt || null,
      lots:     lotsData.updatedAt || null,
    },
    candidates,
    summary: {
      total:   candidates.length,
      totalKg: +candidates.reduce((s, c) => s + c.actKg, 0).toFixed(1),
      ausgeschlossenWegenPlanung: excludedFamiliesHit,
    },
  };
}

app.get('/api/buyback', async (req, res) => {
  try {
    const days = parseInt(req.query.days) || null;
    const planData = await buildWochenplanungData(days);
    const excluded = buildBuybackExcludedFamilies(planData);
    const data = await buildBuybackData(days, excluded);
    res.json(data);
  } catch (e) {
    console.error(e);
    res.status(500).json({ error: e.message });
  }
});

// ─── Abschreiben (abgelaufene Chargen — Lager-ToDo) ───────────────────────────
// Reine Chargen-Checkliste für den Wareneingang/Lager: jede Charge mit
// abgelaufenem MHD, die laut letztem Chargen-Import noch physisch mit
// Bestand > 0 geführt wird. Keine Familien-/Rohware-Zuordnung nötig — einfach
// jede abgelaufene Charge über den kompletten Katalog. Kein eigener "erledigt"-
// Haken nötig: sobald die Charge in MRPeasy abgeschrieben und neu importiert
// wird, verschwindet sie von selbst aus der Liste.
const WRITEOFF_IGNORED_GROUPS = new Set(['Beutel', 'Etiketten', 'Kartons', 'Versandarten']);

function buildAbschreibenData() {
  const artData  = loadArticles();
  const artItems = artData.items || {};
  const lotsData = loadStockLots();
  const lots     = lotsData.lots || {};
  const today    = new Date(); today.setHours(0, 0, 0, 0);

  const items = [];
  for (const [sku, lotArr] of Object.entries(lots)) {
    const art = artItems[sku];
    if (art && WRITEOFF_IGNORED_GROUPS.has(art.group)) continue;

    for (const l of lotArr) {
      if (!isLotExpired(l, today)) continue;
      const exp = parseDeDate(l.verfallsdatum);
      const tageAbgelaufen = Math.round((today - exp) / (1000 * 60 * 60 * 24));

      items.push({
        sku, name: art ? art.name : '', group: art ? art.group : '',
        standort: l.standort || '', lagerort: l.lagerort || '',
        charge: l.charge,
        aufLager: l.aufLager, verfuegbar: l.verfuegbar,
        unit: art ? art.unit : '', weightKg: art ? art.weightKg || 0 : 0,
        verfallsdatum: l.verfallsdatum,
        tageAbgelaufen,
        lieferant: l.lieferant || '',
        actMatchingId: l.actMatchingId || '',
      });
    }
  }

  // Am längsten abgelaufen zuerst — dringendster Fall für den Lagergang zuerst.
  items.sort((a, b) => b.tageAbgelaufen - a.tageAbgelaufen);

  return {
    updatedAt: lotsData.updatedAt || null,
    items,
    summary: {
      total:    items.length,
      skuCount: new Set(items.map(i => i.sku)).size,
    },
  };
}

app.get('/api/abschreiben', (req, res) => {
  try {
    res.json(buildAbschreibenData());
  } catch (e) {
    console.error(e);
    res.status(500).json({ error: e.message });
  }
});

// ─── MHD Extend (umkleben) — Chargen mit < 6 Monaten Restlaufzeit ────────────
// Eigene Liste, bewusst getrennt von "Abschreiben": hier geht's um Chargen,
// die noch NICHT abgelaufen sind, aber bald fällig werden — Kandidaten zum
// Umkleben/Neuetikettieren, solange noch Zeit dafür ist. Sobald eine Charge
// tatsächlich abläuft, taucht sie stattdessen in "Abschreiben" auf (dort
// macht Umkleben keinen Sinn mehr).
const MHD_EXTEND_MONTHS = 6;

// MHD-Risikoberechnung (Etappe 2, David-Vorgabe 28.11.2026): Kunden brauchen
// bei Ankunft 6 Monate Rest-MHD (Minimum), Ziel sind 9 Monate. Die reine
// "Tage bis MHD"-Zahl oben reicht nicht — zwischen "jetzt verschicken" und
// "beim Kunden ankommen" liegt eine Versandkette, die selbst schon MHD
// verbraucht (Produktion falls noch nicht fertig, Transport, bei FBA
// zusätzlich Amazon-Einlagerung UND die Standzeit im Amazon-Lager bis zum
// Verkauf). Bewusst einfache, konservative Pauschalwerte statt einer neuen
// Logistik-Simulation — siehe MHD_PUFFER_TAGE_* unten.
const MHD_KUNDE_MIN_MONATE = 6;
const MHD_KUNDE_ZIEL_MONATE = 9;
// Lokal/FBM: fertige Ware, nur noch der eigentliche Versand bis zum Kunden.
const MHD_PUFFER_TAGE_LOKAL = 5;
// FBA, noch NICHT bei Amazon (Lot-Standort Main site): Produktion+Amazon-
// Einlagerung (FBA_LEAD_TOTAL, s.u.) PLUS eine konservativ angenommene
// Standzeit im Amazon-Lager bis zum Verkauf an den Endkunden (kein Soll-Wert,
// nur eine pauschale Annahme — bei Bedarf später durch echte FBA-Velocity
// ersetzbar).
const MHD_PUFFER_TAGE_FBA_LAGERSTAND = 60;
// FBA, Lot-Standort bereits "Amazon FBA": Produktion/Einlagerung sind schon
// gelaufen, nur noch Rest-Standzeit bis zum Verkauf + kurzer Versand an den
// Endkunden — deutlich kürzerer Puffer als beim noch nicht verschickten Fall.
const MHD_PUFFER_TAGE_FBA_BEREITS_DORT = 33;

// Fertigwarendemontage (Einkauf-Stufe 3, buildWochenplanungData): ab welcher
// Überreichweite eine andere Packungsgröße der Familie demontiert werden darf,
// und wie viel Reichweite danach mindestens stehen bleiben muss. Modul-Ebene,
// weil sowohl die Familien-Berechnung als auch der Cowork-Export (geschützte
// Reichweite je SKU) denselben Wert brauchen.
const FW_DEMONTAGE_MIN_WOCHEN    = 12;
const FW_DEMONTAGE_SCHUTZ_WOCHEN = 8;

function buildMhdExtendData() {
  const artData  = loadArticles();
  const artItems = artData.items || {};
  const lotsData = loadStockLots();
  const lots     = lotsData.lots || {};
  const fbaItems = (loadFbaStock().items) || {};
  const today    = new Date(); today.setHours(0, 0, 0, 0);
  // Kandidatenfenster bis zum ZIEL (9 Monate), damit auch Chargen auftauchen,
  // die das Minimum (6 Monate) noch knapp schaffen, aber vom Ziel schon
  // abweichen — die eigentliche Dringlichkeit zeigt `versandrisiko` je Lot.
  const cutoff   = new Date(today); cutoff.setDate(cutoff.getDate() + MHD_KUNDE_ZIEL_MONATE * 30.44);

  const items = [];
  for (const [sku, lotArr] of Object.entries(lots)) {
    const art = artItems[sku];
    if (art && WRITEOFF_IGNORED_GROUPS.has(art.group)) continue;
    // Hat die Familie eine FBA-Variante? Dann konservativ mit dem längeren
    // FBA-Versandpuffer rechnen, da ein Teil dieser Charge dorthin gehen kann.
    const hatFbaVariante = !!fbaItems[sku + '-FBA'];

    for (const l of lotArr) {
      const exp = parseDeDate(l.verfallsdatum);
      if (!exp || exp < today || exp > cutoff) continue; // noch nicht abgelaufen, aber bald
      const tageBisMhd = Math.round((exp - today) / (1000 * 60 * 60 * 24));

      // Puffer hängt vom TATSÄCHLICHEN Lot-Standort ab, nicht nur davon, ob
      // die Familie eine FBA-Variante hat: eine Charge, die schon bei Amazon
      // liegt, hat Produktion/Einlagerung bereits hinter sich — nur die
      // Restzeit bis zum Verkauf + kurzer Versand an den Kunden zählt noch.
      const liegtBeiFba = /amazon|fba/i.test(l.standort || '');
      const versandPufferTage = liegtBeiFba
        ? MHD_PUFFER_TAGE_FBA_BEREITS_DORT
        : hatFbaVariante
          ? FBA_LEAD_TOTAL + MHD_PUFFER_TAGE_FBA_LAGERSTAND
          : MHD_PUFFER_TAGE_LOKAL;

      // Letztes zulässiges Versanddatum: MHD minus Mindest-Resthaltbarkeit
      // beim Kunden (6 Monate) minus Versand-/Lagerkette bis dahin. Danach
      // ist die Charge nicht mehr risikofrei versendbar — FEFO vorausgesetzt
      // (älteste Charge zuerst, siehe bestehende Skills/Buyback-Logik).
      const letztesVersanddatum = new Date(exp);
      letztesVersanddatum.setDate(letztesVersanddatum.getDate() - Math.round(MHD_KUNDE_MIN_MONATE * 30.44) - versandPufferTage);
      const tageBisLetzterVersand = Math.round((letztesVersanddatum - today) / (1000 * 60 * 60 * 24));
      const versandrisiko = tageBisLetzterVersand < 0;

      items.push({
        sku, name: art ? art.name : '', group: art ? art.group : '',
        standort: l.standort || '', lagerort: l.lagerort || '',
        charge: l.charge,
        aufLager: l.aufLager, verfuegbar: l.verfuegbar,
        unit: art ? art.unit : '', weightKg: art ? art.weightKg || 0 : 0,
        verfallsdatum: l.verfallsdatum,
        tageBisMhd,
        hatFbaVariante,
        liegtBeiFba,
        letztesVersanddatum: letztesVersanddatum.toISOString().slice(0, 10),
        tageBisLetzterVersand,
        versandrisiko,
        lieferant: l.lieferant || '',
        actMatchingId: l.actMatchingId || '',
      });
    }
  }

  // Größtes Risiko zuerst (negativste tageBisLetzterVersand), dann knappstes MHD.
  items.sort((a, b) => a.tageBisLetzterVersand - b.tageBisLetzterVersand || a.tageBisMhd - b.tageBisMhd);

  return {
    updatedAt: lotsData.updatedAt || null,
    period: { months: MHD_KUNDE_MIN_MONATE, minMonate: MHD_KUNDE_MIN_MONATE, zielMonate: MHD_KUNDE_ZIEL_MONATE },
    items,
    summary: {
      total:    items.length,
      skuCount: new Set(items.map(i => i.sku)).size,
      versandrisiko: items.filter(i => i.versandrisiko).length,
    },
  };
}

app.get('/api/mhd-extend', (req, res) => {
  try {
    res.json(buildMhdExtendData());
  } catch (e) {
    console.error(e);
    res.status(500).json({ error: e.message });
  }
});

// ─── PLC (Produktlebenszyklus) ohne manuelle Launchdatumspflege ──────────────
// Etappe 2, David-Vorgabe 28.11.2026: MRPeasy pflegt kein Erstellungsdatum je
// Artikel (geprüft 28.11.2026 — die Spaltenauswahl im Artikel-Modul kennt kein
// "Erstellt am"). Statt dessen das erste tatsächliche Verkaufsdatum aus den
// Shopify-Bestelldaten als Launch-Proxy nutzen — inhaltlich sogar treffender
// als ein MRPeasy-Erstellungsdatum (ein Artikel kann lange vor dem ersten
// Verkauf angelegt worden sein). 7/30/90-Tage-Trend aus denselben Daten.
const PLC_HISTORY_DAYS   = 400; // > 1 Jahr, genug um "neu" von "alter Langsamdreher" zu unterscheiden
const PLC_LAUNCH_MAX_TAGE = 90; // unter diesem Alter: Launch-Phase, noch keine Strategie-Empfehlung

async function buildPlcData() {
  const cfg = loadConfig();
  if (!cfg.shopifyDomain || !cfg.shopifyToken) return { error: 'Shopify nicht konfiguriert', items: [] };

  const shopify   = new ShopifyClient(cfg.shopifyDomain, cfg.shopifyToken);
  const lineItems = await shopify.getLineItems(PLC_HISTORY_DAYS);
  const now       = new Date();

  const bySku = {};
  for (const item of lineItems) {
    const d = new Date(item.date);
    if (isNaN(d.getTime())) continue;
    if (!bySku[item.sku]) bySku[item.sku] = { qty7: 0, qty30: 0, qty90: 0, qtyTotal: 0, firstSale: d, lastSale: d };
    const s = bySku[item.sku];
    const ageTage = (now - d) / 86400000;
    s.qtyTotal += item.qty;
    if (ageTage <= 7)  s.qty7  += item.qty;
    if (ageTage <= 30) s.qty30 += item.qty;
    if (ageTage <= 90) s.qty90 += item.qty;
    if (d < s.firstSale) s.firstSale = d;
    if (d > s.lastSale)  s.lastSale  = d;
  }

  const artData  = loadArticles();
  const artItems = artData.items || {};
  const minVelocityForStock = cfg.minVelocityForStock || 10;
  const adHocMaxVelocity    = cfg.adHocMaxVelocity    || 5;

  const items = [];
  for (const [nr, art] of Object.entries(artItems)) {
    if ((art.group || '') === 'Rohstoffe') continue;
    if (/-9(\.\d+)?$/i.test(nr)) continue; // Herstellergebinde, keine Endkunden-Verkaufseinheit

    const s = bySku[nr];
    if (!s) {
      items.push({
        sku: nr, name: art.name,
        status: 'nicht bewertbar', grund: `Kein Verkauf in den letzten ${PLC_HISTORY_DAYS} Tagen`,
        tatsaechlicheStrategie: null, empfohleneStrategie: null, abweichung: false,
      });
      continue;
    }

    const tageSeitErstverkauf = Math.round((now - s.firstSale) / 86400000);
    // "istLaunch" heißt nur: kein sichtbarer Verkauf in den letzten
    // PLC_HISTORY_DAYS (400) Tagen VOR diesem ersten Treffer — das ist ein
    // Proxy, kein belegtes Launchdatum (David-Vorgabe 28.11.2026). Ein
    // Artikel, der vor über 400 Tagen zuletzt verkauft wurde und jetzt
    // wieder anläuft, sieht aus denselben Daten identisch aus wie ein
    // echtes Neuprodukt — beide werden hier bewusst gleich behandelt (erst
    // beobachten, keine Empfehlung), nie fälschlich als "alter Langsamdreher"
    // eingestuft, aber auch nicht automatisch als sicher neu verkauft.
    const istLaunch = tageSeitErstverkauf < PLC_LAUNCH_MAX_TAGE;
    const vPW7  = +(s.qty7  / 1        ).toFixed(1);
    const vPW30 = +(s.qty30 / (30 / 7) ).toFixed(1);
    const vPW90 = +(s.qty90 / (90 / 7) ).toFixed(1);

    const tatsaechlicheStrategie = vPW90 >= minVelocityForStock ? 'lagerartikel'
      : vPW90 < adHocMaxVelocity ? 'ad-hoc' : 'mitteldreher';

    let empfohleneStrategie, status;
    if (istLaunch) {
      status = 'launch';
      empfohleneStrategie = 'noch beobachten (keine Verkäufe vor mehr als ' + PLC_LAUNCH_MAX_TAGE + ' Tagen sichtbar — echtes Neuprodukt oder lange Verkaufspause, Daten zu dünn für eine Empfehlung)';
    } else {
      status = 'etabliert';
      if (vPW30 >= minVelocityForStock && vPW90 >= minVelocityForStock) empfohleneStrategie = 'lagerartikel';
      else if (vPW30 < adHocMaxVelocity && vPW90 < adHocMaxVelocity) empfohleneStrategie = 'ad-hoc';
      else empfohleneStrategie = 'unverändert (Grenzbereich)';
    }

    const abweichung = !istLaunch
      && empfohleneStrategie !== 'unverändert (Grenzbereich)'
      && empfohleneStrategie !== tatsaechlicheStrategie;

    items.push({
      sku: nr, name: art.name,
      status,
      tageSeitErstverkauf,
      vPW7, vPW30, vPW90,
      tatsaechlicheStrategie,
      empfohleneStrategie,
      abweichung,
    });
  }

  // Abweichungen zuerst (handlungsrelevant), dann nach Verkaufsgeschwindigkeit.
  items.sort((a, b) => (b.abweichung - a.abweichung) || ((b.vPW90 || 0) - (a.vPW90 || 0)));

  return {
    period: { historyDays: PLC_HISTORY_DAYS, launchMaxTage: PLC_LAUNCH_MAX_TAGE, minVelocityForStock, adHocMaxVelocity },
    items,
    summary: {
      total: items.length,
      launch: items.filter(i => i.status === 'launch').length,
      nichtBewertbar: items.filter(i => i.status === 'nicht bewertbar').length,
      abweichungen: items.filter(i => i.abweichung).length,
    },
  };
}

app.get('/api/plc', async (req, res) => {
  try {
    res.json(await buildPlcData());
  } catch (e) {
    console.error(e);
    res.status(500).json({ error: e.message });
  }
});

// ─── FBA Wochenplanung ────────────────────────────────────────────────────────
// Lead times: 7 Tage Produktion + 14 Tage Amazon Einlagerung = 21 Tage gesamt

const FBA_PROD_DAYS   = 7;
const FBA_AMAZON_DAYS = 14;
const FBA_LEAD_TOTAL  = FBA_PROD_DAYS + FBA_AMAZON_DAYS;

// Fallback-Mindestbestand für FBM/Shopify, falls in MRPeasy kein minQty gepflegt
// ist — verhindert, dass der komplette Main-Lagerbestand als "FBA-Überbestand"
// gilt und leergeräumt wird, nur weil niemand einen Mindestbestand eingetragen hat.
const FBM_MIN_FALLBACK_WEEKS = 2;

app.get('/api/fba-planung', (req, res) => {
  try {
    const cfg       = loadConfig();
    const fbaTargetDays = cfg.fbaTargetDays || 42;

    const fbaData      = loadFbaStock();
    const fbaItems     = fbaData.items || {};
    const mainData     = loadStock();
    const mainItems    = mainData.items || {};
    const artData      = loadArticles();
    const artItems     = artData.items || {};
    const shipData     = loadFbaShipments();
    const inTransit    = shipData.inTransit || {};
    // Geplante (noch nicht physisch vorhandene), abgelaufene und gesperrte
    // Chargen gehören nicht zum verfügbaren Main-Bestand — dieselbe zentrale
    // Bereinigung wie in /api/wochenplanung (David-Vorgabe 16.12.2026).
    const expiredStock = computeExpiredStockMaps();

    // Datenbasis (eine Quelle pro Lager):
    // MRPeasy "Main site"      → mainItems (FBM-Fertigware + Rohware, FNSKU-Label
    //                             sitzt schon seit der Produktion drauf — kein
    //                             separates Transit-/Zwischenlager mehr nötig)
    // MRPeasy "Amazon FBA"     → ignoriert (Umbuchung damit Ware aus ERP verschwindet)
    // Sellerboard Shipments    → inTransit (versendet, auf dem Weg zu Amazon)
    // Sellerboard Lager        → fbaStock (aktuell im Amazon Warehouse verfügbar)

    const result = [];

    for (const [skuFba, fba] of Object.entries(fbaItems)) {
      const skuBase    = skuFba.replace(/-FBA$/i, '');
      const main       = mainItems[skuBase]    || { available: 0, inStock: 0 };
      const mainAvail  = (main.available || 0) - excludedStockOf(expiredStock, skuBase);
      const art        = artItems[skuBase]     || null;

      const trData       = inTransit[skuFba] || { shipped: 0, received: 0 };
      const enRoute      = Math.max(0, (trData.shipped || 0) - (trData.received || 0)); // Sellerboard Shipments: auf dem Weg
      const velocity     = fba.velocity > 0 ? fba.velocity
                         : (fba.daysLeft > 0 && fba.fbaStock > 0 ? fba.fbaStock / fba.daysLeft : 0);

      // Pipeline = unterwegs zu Amazon (Shipments) + im Amazon Warehouse (Sellerboard)
      const pipelineTotal = fba.fbaStock + enRoute;
      const pipelineDays  = velocity > 0 ? pipelineTotal / velocity : 999;

      // Was noch aus MAIN vorbereitet + versendet werden muss
      // Höherer Wert aus Sellerboards eigener Empfehlung und Amazons offiziellem
      // Ship-In-Vorschlag — siehe gleicher Fix in /api/wochenplanung.
      const recommendation   = Math.max(fba.recommendedReorder || 0, fba.recommendedShipIn || 0);
      const nochZuSenden     = Math.max(0, recommendation - enRoute);

      // Aus FBM-Überbestand entnehmen?
      const fbmMinQty        = art ? (art.minQty || 0) : 0;
      const mainOverstock    = Math.max(0, mainAvail - fbmMinQty);
      const ausMainEntnehmen = Math.min(nochZuSenden, mainOverstock);
      const zuProduzierenFba = Math.max(0, nochZuSenden - ausMainEntnehmen);

      // Kritisch = unter Lead Time (kann nicht rechtzeitig nachfüllen)
      // Warn = unter Zielreichweite (35 Tage)
      const status = pipelineDays < FBA_LEAD_TOTAL ? 'kritisch'
                   : pipelineDays < fbaTargetDays  ? 'warn' : 'ok';

      result.push({
        skuFba, skuBase,
        name:     fba.title || (art ? art.name : skuBase),
        asin:     fba.asin || '',
        fbaStock:      fba.fbaStock,
        velocity:      +velocity.toFixed(2),
        daysLeft:      fba.daysLeft,
        enRoute,                             // Sellerboard Shipments (versendet, unterwegs)
        mainStock:     mainAvail,
        fbmMinQty,
        mainOverstock,
        pipelineTotal: Math.round(pipelineTotal),
        pipelineDays:  pipelineDays < 999 ? +pipelineDays.toFixed(1) : 999,
        recommendation: Math.round(recommendation),
        nochZuSenden:   Math.round(nochZuSenden),
        ausMainEntnehmen: Math.round(ausMainEntnehmen),
        zuProduzierenFba: Math.round(zuProduzierenFba),
        status,
      });
    }

    const stOrd = { kritisch: 0, warn: 1, ok: 2 };
    result.sort((a, b) => (stOrd[a.status] - stOrd[b.status]) || (a.pipelineDays - b.pipelineDays));

    res.json({
      updatedAt: { fbaStock: fbaData.updatedAt || null, main: mainData.updatedAt || null, shipments: shipData.updatedAt || null },
      leadTimes: { prodDays: FBA_PROD_DAYS, amazonDays: FBA_AMAZON_DAYS, totalDays: FBA_LEAD_TOTAL, fbaTargetDays },
      summary: {
        total:    result.length,
        kritisch: result.filter(r => r.status === 'kritisch').length,
        warn:     result.filter(r => r.status === 'warn').length,
        ok:       result.filter(r => r.status === 'ok').length,
        zuVersenden:   result.reduce((s, r) => s + r.nochZuSenden, 0),
        zuProduzieren: result.reduce((s, r) => s + r.zuProduzierenFba, 0),
      },
      items: result,
    });
  } catch (e) {
    console.error(e);
    res.status(500).json({ error: e.message });
  }
});

// ─── Aktive Artikel (ACTIVE = ja) ────────────────────────────────────────────

app.get('/api/active-articles', (req, res) => {
  try {
    const artData      = loadArticles();
    const artItems     = artData.items || {};
    const mainData     = loadStock();
    const mainItems    = mainData.items || {};
    const fbaData      = loadFbaStock();
    const fbaItems     = fbaData.items || {};
    const expiredStock = computeExpiredStockMaps();

    const result = [];
    for (const [nr, art] of Object.entries(artItems)) {
      if (!art.active) continue;
      const skuFba      = nr + '-FBA';
      const main        = mainItems[nr]      || { available: 0 };
      const fba         = fbaItems[skuFba]   || null;
      const mainStock   = (main.available || 0) - excludedStockOf(expiredStock, nr);
      const fbaStock    = fba ? fba.fbaStock : null;
      const totalStock  = mainStock + (fbaStock || 0);
      const unterMin    = art.minQty > 0 && mainStock < art.minQty;

      result.push({
        nr, name: art.name, group: art.group || '', unit: art.unit || '',
        mainStock, fbaStock, hasFba: !!fba, totalStock,
        minQty: art.minQty || 0, unterMin,
        status: totalStock === 0 ? 'nullbestand' : 'ok',
      });
    }

    result.sort((a, b) => {
      if (a.status !== b.status) return a.status === 'nullbestand' ? -1 : 1;
      if (a.unterMin !== b.unterMin) return a.unterMin ? -1 : 1;
      return a.nr.localeCompare(b.nr);
    });

    res.json({
      total:       result.length,
      nullbestand: result.filter(r => r.status === 'nullbestand').length,
      unterMin:    result.filter(r => r.unterMin).length,
      updatedAt:   { articles: artData.updatedAt || null, main: mainData.updatedAt || null, fba: fbaData.updatedAt || null },
      items: result,
    });
  } catch (e) {
    console.error(e);
    res.status(500).json({ error: e.message });
  }
});

// ─── Lagerübersicht (Multichannel, Demand-Matrix) ────────────────────────────
//
// Gruppiert alle Artikel nach Produktfamilie (Prefix, z.B. CREAT-FP).
// Pro Familie: 4 Lager + Demand-Matrix (FBM direkt + Bundles + FBA).

const getFamilyKey = sku =>
  sku.replace(/-FBA$/i, '').replace(/\.\d+$/, '').replace(/-\d+$/, '');

app.get('/api/lagerbestand', async (req, res) => {
  try {
    const cfg       = loadConfig();
    const days      = parseInt(req.query.days) || cfg.forecastDays || 90;
    const weeks     = days / 7;
    const fbmTargetDays    = cfg.fbmTargetDays  || 21;
    const fbaTargetDays    = cfg.fbaTargetDays  || 42;
    const FBM_TARGET_WEEKS = fbmTargetDays / 7;
    const FBA_TARGET_WEEKS = fbaTargetDays / 7;

    const artData      = loadArticles();
    const artItems     = artData.items || {};
    const mainData     = loadStock();
    const mainItems    = mainData.items || {};
    const fbaData      = loadFbaStock();
    const fbaItems     = fbaData.items || {};
    const partsData    = loadParts();
    const partsMap     = partsData.mapping || {};
    const skuTargets   = loadSkuTargets();
    // Nicht bestätigte (Geplant/Angefordert/Abgebrochen/RMA), abgelaufene
    // und gesperrte Chargen gehören nicht zum verfügbaren Bestand —
    // dieselbe zentrale Bereinigung wie in /api/wochenplanung
    // (David-Vorgabe 16.12.2026).
    const expiredStock = computeExpiredStockMaps();

    // Shopify Demand (optional — graceful wenn nicht verbunden)
    let lineItems = [];
    if (cfg.shopifyDomain && cfg.shopifyToken) {
      const shopify = new ShopifyClient(cfg.shopifyDomain, cfg.shopifyToken);
      lineItems = await shopify.getLineItems(days);
    }

    // Demand-Aggregation pro Basis-SKU aus Shopify
    // shopify.js löst Bundles bereits auf: isBundle, bundleFactor, originalSku, qty=resolvedQty
    const shopifyDemand = {};
    for (const item of lineItems) {
      const sku = item.sku; // immer die Basis-SKU
      if (!shopifyDemand[sku]) shopifyDemand[sku] = { direct: 0, bundles: {} };
      if (!item.isBundle) {
        shopifyDemand[sku].direct += item.qty;
      } else {
        const f = item.bundleFactor;
        if (!shopifyDemand[sku].bundles[f])
          shopifyDemand[sku].bundles[f] = { originalSku: item.originalSku, factor: f, bundleSales: 0, baseUnits: 0 };
        shopifyDemand[sku].bundles[f].bundleSales += item.qty / f;
        shopifyDemand[sku].bundles[f].baseUnits   += item.qty;
      }
    }

    // Produktfamilien aufbauen
    const families = {};
    for (const [nr, art] of Object.entries(artItems)) {
      if ((art.group || '') === 'Rohstoffe') continue;
      const fk = getFamilyKey(nr);
      if (!families[fk]) families[fk] = {
        familyKey: fk, familyName: '', active: false,
        skus: {}, fbaSku: null, rohwareNr: null, rohwareName: null,
      };
      const fam = families[fk];
      // Größen-Suffix extrahieren (5, 5.3, 5-FBA, 9, …)
      const suffixMatch = nr.match(new RegExp('^' + fk.replace(/[.*+?^${}()|[\]\\]/g, '\\$&') + '-(.+)$', 'i'));
      const suffix = suffixMatch ? suffixMatch[1] : nr;
      fam.skus[suffix] = { sku: nr, name: art.name, active: art.active,
        weightKg: art.weightKg || 0, unit: art.unit || 'Stk.', minQty: art.minQty || 0 };
      if (art.active) fam.active = true;
      if (!fam.familyName) {
        // Produktname: Größenangabe am Ende abschneiden
        fam.familyName = art.name.replace(/\s*[\-–]\s*\d+[\.,]?\d*\s*(kg|g|ml|l)\b.*/i, '').trim();
      }
      if (nr.toUpperCase().endsWith('-FBA')) fam.fbaSku = nr;
      if (!fam.rohwareNr && partsMap[fk]) {
        fam.rohwareNr   = partsMap[fk].rohwareNr;
        fam.rohwareName = partsMap[fk].rohwareName;
      }
    }

    // Ergebnis aufbauen
    const result = [];
    for (const fam of Object.values(families)) {
      const primarySku = fam.familyKey + '-5';  // 1kg = Basiseinheit
      const fba        = fam.fbaSku ? fbaItems[fam.fbaSku] : null;
      const main       = mainItems[primarySku] || { available: 0, inStock: 0 };
      const mainAvail  = (main.available || 0) - excludedStockOf(expiredStock, primarySku);
      const rawArt     = fam.rohwareNr ? artItems[fam.rohwareNr] : null;
      const rawAvail   = rawArt ? (rawArt.available || 0) - excludedStockOf(expiredStock, fam.rohwareNr) : 0;
      const artTarget  = skuTargets[primarySku] || {};
      const fbmTargetWeeks = artTarget.targetMonths ? artTarget.targetMonths * 4.33 : FBM_TARGET_WEEKS;

      // Demand-Matrix aus Shopify
      const sd = shopifyDemand[primarySku] || { direct: 0, bundles: {} };
      const directPW = sd.direct / weeks;
      const bundleRows = Object.values(sd.bundles)
        .map(b => ({
          originalSku:     b.originalSku,
          factor:          b.factor,
          bundleSalesPW:   +(b.bundleSales / weeks).toFixed(1),
          baseUnitsPW:     +(b.baseUnits   / weeks).toFixed(1),
        }))
        .sort((a, b) => a.factor - b.factor);
      const fbmBundleTotal = bundleRows.reduce((s, b) => s + b.baseUnitsPW, 0);
      const fbmTotal   = directPW + fbmBundleTotal;
      const fbaPerWeek = fba ? (fba.velocity || 0) * 7 : 0;
      const totalPW    = fbmTotal + fbaPerWeek;

      // Reichweiten
      const mainRwWeeks = fbmTotal > 0 ? mainAvail / fbmTotal : null;
      const fbaDays     = fba ? fba.daysLeft : null;

      // Status (schlechtester Kanal bestimmt Gesamtstatus)
      let status = 'ok';
      const fbmCrit  = mainRwWeeks !== null && mainRwWeeks < fbmTargetWeeks * 0.5;
      const fbmWarn  = mainRwWeeks !== null && mainRwWeeks < fbmTargetWeeks;
      const fbaCrit  = fba && fbaDays !== null && fbaDays < 21;
      const fbaWarn  = fba && fbaDays !== null && fbaDays < 42;
      if (fbmCrit || fbaCrit) status = 'kritisch';
      else if (fbmWarn || fbaWarn) status = 'warn';

      // Andere Größen aus der Familie (nicht -5 und nicht -FBA und nicht -9)
      const otherSizes = Object.entries(fam.skus)
        .filter(([suffix]) => suffix !== '5' && !suffix.toUpperCase().includes('FBA') && suffix !== '9')
        .map(([suffix, info]) => ({
          suffix, sku: info.sku, name: info.name, active: info.active,
          available: ((mainItems[info.sku] || {}).available || 0) - excludedStockOf(expiredStock, info.sku),
          unit: info.unit,
        }));

      result.push({
        familyKey:   fam.familyKey,
        familyName:  fam.familyName || fam.familyKey,
        active:      fam.active,
        primarySku,
        fbaSku:      fam.fbaSku || null,
        status,
        stock: {
          rohware:  rawArt ? { sku: fam.rohwareNr, name: rawArt.name, available: rawAvail, unit: rawArt.unit } : null,
          main:     { available: mainAvail, inStock: main.inStock },
          fba:      fba ? { available: fba.fbaStock, daysLeft: fba.daysLeft, velocity: fba.velocity || 0 } : null,
        },
        demand: {
          fbmDirect:     +directPW.toFixed(1),
          fbmBundles:    bundleRows,
          fbmBundleTotal: +fbmBundleTotal.toFixed(1),
          fbmTotal:      +fbmTotal.toFixed(1),
          fbaPerWeek:    +fbaPerWeek.toFixed(1),
          totalPerWeek:  +totalPW.toFixed(1),
          fbmShare: totalPW > 0 ? Math.round(fbmTotal / totalPW * 100) : 0,
          fbaShare: totalPW > 0 ? Math.round(fbaPerWeek / totalPW * 100) : 0,
          hasDemand: totalPW > 0,
        },
        reichweite: {
          mainWeeks:      mainRwWeeks !== null ? +mainRwWeeks.toFixed(1) : null,
          fbaDays,
          fbmTargetWeeks: +fbmTargetWeeks.toFixed(1),
          fbaTargetWeeks: FBA_TARGET_WEEKS,
        },
        otherSizes,
      });
    }

    const stOrd = { kritisch: 0, warn: 1, ok: 2 };
    result.sort((a, b) => {
      if (a.status !== b.status) return stOrd[a.status] - stOrd[b.status];
      if (a.active !== b.active) return a.active ? -1 : 1;
      return b.demand.totalPerWeek - a.demand.totalPerWeek;
    });

    res.json({
      period:    { days, weeks: +weeks.toFixed(1) },
      updatedAt: { articles: artData.updatedAt || null, main: mainData.updatedAt || null, fba: fbaData.updatedAt || null },
      summary: {
        total:    result.length,
        active:   result.filter(r => r.active).length,
        kritisch: result.filter(r => r.status === 'kritisch').length,
        warn:     result.filter(r => r.status === 'warn').length,
      },
      families: result,
    });
  } catch (e) {
    console.error(e);
    res.status(500).json({ error: e.message });
  }
});

// ─── Wochenplanung ────────────────────────────────────────────────────────────
// Beantwortet 5 Planungsfragen pro Produktfamilie:
//   1. Was muss zu Amazon gesendet werden?
//   2. Was für FBA-Transit produzieren?
//   3. Was für FBM produzieren?
//   4. Was einkaufen (Rohware)?
//   5. Reichweiten-Übersicht

async function buildWochenplanungData(reqDays) {
    const cfg               = loadConfig();
    const days              = reqDays || cfg.forecastDays || 90;
    const weeks             = days / 7;
    const fbmTargetDays     = cfg.fbmTargetDays     || 21;
    const rohwareTargetDays = cfg.rohwareTargetDays || 42;
    // Anbruch-Zielreichweite (Eimer + zugehöriger offener Nachfüllsack, ein
    // gemeinsamer logischer Bestand — David-Vorgabe 28.11.2026) ist bewusst
    // ein EIGENER Wert, unabhängig von fbmTargetDays (Fertigware-Lagerreich-
    // weite). Eine Änderung des einen Werts darf den anderen nie mitziehen.
    const anbruchTargetDays = cfg.anbruchTargetDays || 21;
    // Ad-hoc-Fertigware (David-Vorgabe 29.11.2026): eigener, bewusst
    // niedrigerer Zielwert für Mittel-/Langsamdreher (tier !== schnelldreher)
    // — dort wird nur zum konkreten Kundenauftrag produziert, kein
    // Lagerpuffer zur Zielreichweite. Default 0 = kein Puffer.
    const adHocFbmTargetDays = cfg.adHocFbmTargetDays ?? 0;
    const fbaTargetDays     = cfg.fbaTargetDays     || 42;
    const minVelocityForStock = cfg.minVelocityForStock || 10;
    const adHocMaxVelocity  = cfg.adHocMaxVelocity  || 5;
    const targetWeeks        = fbmTargetDays / 7;
    const anbruchTargetWeeks = anbruchTargetDays / 7;
    const adHocFbmTargetWeeks = adHocFbmTargetDays / 7;

    const artData      = loadArticles();
    const artItems     = artData.items || {};
    const mainData     = loadStock();
    const mainItems    = mainData.items || {};
    const fbaData      = loadFbaStock();
    const fbaItems     = fbaData.items || {};
    const shipData     = loadFbaShipments();
    const inTransit    = shipData.inTransit || {};
    const partsData    = loadParts();
    const partsMap     = partsData.mapping || {};
    const poData       = loadPurchaseOrders();
    const poIncoming   = poData.incoming || {};
    const lotsBySku    = loadStockLots().lots || {};
    const moOpen       = loadProductionOrders().open || {};
    const skuTargets   = loadSkuTargets();
    // Individuelle Zielreichweite je SKU/Artikelnr. (Tage) — gesetzt über
    // POST /api/sku-targets mit field "targetDays", dieselbe Datei/Mechanik
    // für Fertigware UND A-Rohware (keine zweite Stammdatenpflege). Ohne
    // Eintrag gilt der jeweilige globale Wert unverändert.
    const targetDaysOverrideFor = sku => (skuTargets[sku] && skuTargets[sku].targetDays) || null;
    // Anbruch-Zielreichweite ist ein EIGENES Feld (anbruchTargetDays),
    // bewusst unter derselben A-Artikelnummer (rohwareNr) wie die Rohware-
    // Gesamtreichweite (targetDays) — David-Vorgabe 28.11.2026: beide
    // Zielwerte betreffen dieselbe Artikelnummer, müssen aber unabhängig
    // voneinander überschreibbar sein.
    const anbruchTargetDaysOverrideFor = rohwareNr => (skuTargets[rohwareNr] && skuTargets[rohwareNr].anbruchTargetDays) || null;
    const anbruchTargetWeeksFor = rohwareNr => {
      const overrideDays = anbruchTargetDaysOverrideFor(rohwareNr);
      return overrideDays ? overrideDays / 7 : anbruchTargetWeeks;
    };
    const targetWeeksFor = (sku, fallbackWeeks = targetWeeks) => {
      const overrideDays = targetDaysOverrideFor(sku);
      return overrideDays ? overrideDays / 7 : fallbackWeeks;
    };
    const today        = new Date(); today.setHours(0, 0, 0, 0);
    // Offene MOs: nur die NICHT kundengebundene Restmenge gilt als erwarteter
    // freier Bestand (David-Vorgabe 16.12.2026). Live in MRPeasy geprüft: ein
    // Kundenauftrag, der aus einem MO bedient wird, senkt NICHT "Verfügbar"
    // (current), sondern nur "Erwartet, verfügbar" — die kundengebundene Menge
    // ist also weder Bedarf in current noch freier Zulauf. Beispiel: MO 150 Stk,
    // davon 1 Stk für einen Kundenauftrag → 149 Stk frei erwartet, die nicht
    // erneut vorgeschlagen werden. Ein reiner Kunden-MO (Menge = CO-Menge) hat
    // 0 Stk frei. Die CO-Menge je MO steht in der Spalte "Kundenaufträge"
    // ("CO06123 1 Stk.", je Auftrag eine Zeile); ist dort keine Stückzahl
    // lesbar, gilt der ganze MO als kundengebunden (wie bis 16.12.2026).
    const moOrdersOf        = sku => (moOpen[sku] || {}).orders || [];
    const moCoStk           = o => {
      if (!o.co) return 0;
      const stk = [...String(o.co).matchAll(/(\d+(?:[.,]\d+)?)\s*Stk/g)].reduce((s, m) => s + parseFloat(m[1].replace(',', '.')), 0);
      return stk > 0 ? Math.min(o.menge, stk) : o.menge;
    };
    const moOpenQtyGeneralOf = sku => moOrdersOf(sku).reduce((s, o) => s + Math.max(0, o.menge - moCoStk(o)), 0);
    const moOpenQtyCoOf      = sku => moOrdersOf(sku).reduce((s, o) => s + moCoStk(o), 0);
    const moHasCoOf          = sku => moOrdersOf(sku).some(o => !!o.co);

    // Abgelaufene UND gesperrte Chargen dürfen nirgends als verfügbar gelten
    // — weder für den Einkauf-Pool noch für Produktions-/Versand-Entschei-
    // dungen (David-Vorgabe 28.11.2026). Nur fürs Main-Lager möglich, da nur
    // das aus dem MRPeasy-Chargen-Import (stock-lots.json) stammt; Amazon-
    // FBA-Bestand kommt aus Sellerboard, das keine Chargen-/MHD-/Lagerort-
    // Daten liefert und daher hier unverändert bleibt (wird separat über die
    // FBA-Sellerboard-Zahlen abgesichert, siehe dort).
    const expiredStock  = computeExpiredStockMaps();
    const mainExcludedOf = sku => excludedStockOf(expiredStock, sku);
    // Kein Floor bei 0: ein negativer MRPeasy-"Verfügbar"-Wert (oversold/
    // Fehlbestand gegen einen bereits bestätigten, noch nicht gedeckten
    // Kundenauftrag) ist ein echtes Bedarfssignal und darf nicht verloren
    // gehen (David-Vorgabe 16.12.2026, Fall CO10570/DL-ME-PL-9). Jede
    // Verwendungsstelle klemmt das jeweilige ENDERGEBNIS (rawNeed, buyKg,
    // sendableNow, …) ohnehin schon selbst auf 0 — hier zu klemmen würde
    // den Fehlbestand nur vorher unsichtbar machen, nicht ihn vermeiden.
    const mainAvailOf   = sku => ((mainItems[sku] || {}).available || 0) - mainExcludedOf(sku);
    const mainExpiredOf = sku => expiredStock.main[sku] || 0;
    const mainBlockedOf = sku => expiredStock.blocked[sku] || 0;

    // Shopify Demand aggregieren (einmalig vor der Familienloop)
    let lineItems = [];
    if (cfg.shopifyDomain && cfg.shopifyToken) {
      try {
        const shopify = new ShopifyClient(cfg.shopifyDomain, cfg.shopifyToken);
        lineItems = await shopify.getLineItems(days);
      } catch { /* graceful degradation: kein Shopify → velocity = 0 */ }
    }

    // Einmalige B2B-Ausreißer (manuell eingetragen, siehe /api/excluded-orders)
    // fließen nicht in die Forecast-Verkaufsgeschwindigkeit ein — weder in den
    // FBM-Zielbestand noch in den -9-Direktverkauf. Regulärer Absatz bleibt
    // unberührt; offene Bestellungen dieser Aufträge zählen über MRPeasys
    // "Verfügbar" ohnehin weiter mit (nicht Teil dieses Filters).
    const excludedOrderNames = new Set(loadExcludedOrders().orders.map(o => o.orderName));
    // B2B-Direktverkauf (-9-Sack an Großhandel) ist nur forecastrelevant, wenn
    // die Rohware-Nr. hier manuell freigegeben ist (siehe /api/b2b-freigabe) —
    // sonst löst er keinen prognostizierten Sicherheitsbestand aus.
    const b2bFreigegebenSet = new Set(loadB2bFreigabe().rohwareNrs.map(r => r.rohwareNr));
    if (excludedOrderNames.size > 0) lineItems = lineItems.filter(i => !excludedOrderNames.has(i.orderName));

    // Demand pro Basis-SKU (Shopify-Bundles bereits aufgelöst)
    const shopifyDemand = {};
    for (const item of lineItems) {
      const sku = item.sku;
      if (!shopifyDemand[sku]) shopifyDemand[sku] = { direct: 0, bundles: {} };
      if (!item.isBundle) {
        shopifyDemand[sku].direct += item.qty;
      } else {
        const f = item.bundleFactor;
        if (!shopifyDemand[sku].bundles[f])
          shopifyDemand[sku].bundles[f] = { baseUnits: 0 };
        shopifyDemand[sku].bundles[f].baseUnits += item.qty;
      }
    }

    const families = [];

    for (const [prefix, rohInfo] of Object.entries(partsMap)) {
      const sack9Sku  = prefix + '-9';
      const sack9Art  = artItems[sack9Sku];
      const sackKg    = sack9Art ? (sack9Art.weightKg || 25) : 25;
      const pool9Stk  = mainAvailOf(sack9Sku);
      // Rohwarenpool = lose Rohware (Artikelnr. A...) + bereits virtuell in
      // -9-Gebinde umproduzierte Ware. Beides ist im Bestellkreislauf
      // äquivalent (Einkauf → sofortige virtuelle Umproduktion in -9), siehe
      // Planung-Endpunkt (Zeile ~1175), das hier fehlte bisher. Beide Seiten
      // abzüglich abgelaufener UND gesperrter Chargen — beides ist nicht einsetzbar.
      const rawArt    = artItems[rohInfo.rohwareNr];
      const rawKg     = Math.max(0, (rawArt ? (rawArt.available || 0) : 0) - mainExcludedOf(rohInfo.rohwareNr));
      const poolKg    = pool9Stk * sackKg + rawKg;
      const poolExpiredKg = +(mainExpiredOf(sack9Sku) * sackKg + mainExpiredOf(rohInfo.rohwareNr)).toFixed(1);
      const poolBlockedKg = +(mainBlockedOf(sack9Sku) * sackKg + mainBlockedOf(rohInfo.rohwareNr)).toFixed(1);

      // Volle, ungeöffnete Rohware-Chargen (Verfügbar == Ursprungsgewicht des
      // Großgebindes) entstehen z.B. durch eine Disassembly-Order, die einen
      // -9-Sack für die Produktion in die A-Artikelnummer zurückbaut. Solange
      // so eine Charge unangetastet ist, ist sie physisch weiterhin ein
      // kompletter -9-Sack — nur buchhalterisch auf der Rohware-Nummer. Zählt
      // daher für den -9-Bedarf als zusätzlicher -9-Bestand statt als
      // generische, bereits angebrochene Rohware.
      const rawLotsValid   = (lotsBySku[rohInfo.rohwareNr] || []).filter(l => !isLotExpired(l, today) && !isLotBlocked(l));
      const fullWeightLots = rawLotsValid.filter(l => +((l.verfuegbar || 0).toFixed(1)) === +sackKg.toFixed(1));
      const fullWeightUnits = fullWeightLots.length;
      const fullWeightKg    = Math.min(rawKg, +fullWeightLots.reduce((s, l) => s + (l.verfuegbar || 0), 0).toFixed(2));
      const partialRawKg    = +(rawKg - fullWeightKg).toFixed(2);

      // Direktverkauf der -9-Großgebinde selbst (z.B. 25kg-Sack B2B/Großhandel
      // über Shopify) — wird sonst nirgends erfasst, weil die sizes-Schleife
      // unten nur -1 bis -5 betrachtet und -9 nur als Rohware-Pool behandelt.
      // Ohne das läuft der Pool leer, ohne dass je ein Einkauf ausgelöst wird.
      const sd9          = shopifyDemand[sack9Sku] || { direct: 0, bundles: {} };
      const bundleUnits9 = Object.values(sd9.bundles).reduce((s, b) => s + b.baseUnits, 0);
      const totalUnits9  = sd9.direct + bundleUnits9;
      const velocityPW9  = weeks > 0 ? totalUnits9 / weeks : 0;
      const targetStk9   = Math.ceil(velocityPW9 * anbruchTargetWeeksFor(rohInfo.rohwareNr));
      const pool9StkEquiv = pool9Stk + fullWeightUnits;
      const rawNeed9      = Math.max(0, targetStk9 - pool9StkEquiv);
      const direct9Kg      = rawNeed9 * sackKg;
      // B2B-Direktverkauf ist nur forecastrelevant (treibt Demontage/Einkauf),
      // wenn die Rohware hier manuell als wiederkehrender B2B-Bedarf freige-
      // geben ist — sonst bleibt direct9Kg nur informativ sichtbar und fließt
      // NICHT in totalProdKg ein (Default: kein prognostizierter B2B-Puffer).
      // Bereits bestätigter Fehlbedarf (Pool schon vor Zielbestandsrechnung
      // negativ, z.B. offener/"Nicht gebucht"-Kundenauftrag direkt auf das
      // -9-Gebinde, MRPeasy "Verfügbar" < 0) ist kein Forecast/keine
      // vorsorgliche Zielmenge, sondern ein konkret schon existierender
      // Auftrag — der zählt IMMER zum Einkauf, unabhängig von der B2B-
      // Freigabe (die nur die velocity-basierte Zielmenge gated). Kein
      // Doppelzählen: dieselbe Zahl fließt nur hier, nicht nochmal über
      // poolKgForBuy/leftoverUnits9 (die bei negativem Pool bereits 0 sind).
      const fehlbedarf9Stk     = Math.max(0, -pool9StkEquiv);
      const direct9Freigegeben = b2bFreigegebenSet.has(rohInfo.rohwareNr);
      const direct9KgEffective = direct9Freigegeben ? direct9Kg : fehlbedarf9Stk * sackKg;
      // Rest des -9-äquivalenten Bestands, der nicht schon für den eigenen
      // -9-Zielbestand gebunden ist, steht für FBM/FBA-Produktion zur
      // Verfügung — ein ungenutzter voller -9-Sack/Charge kann jederzeit
      // dafür aufgemacht werden. Verhindert, dass pool9Stk doppelt abgezogen
      // wird (einmal hier, einmal schon in rawNeed9 oben).
      const leftoverUnits9 = Math.max(0, pool9StkEquiv - targetStk9);
      const poolKgForBuy   = +(leftoverUnits9 * sackKg + partialRawKg).toFixed(2);

      // FBM Produktion: alle Größen -1 bis -5 die aktiv sind
      const sizes = ['1','2','3','4','5'];
      const fbmProduction = [];
      for (const sz of sizes) {
        const sku = prefix + '-' + sz;
        const art = artItems[sku];
        // Bewusst NICHT auf art.active filtern — das ACTIVE-Flag in MRPeasy wird
        // nicht zuverlässig gepflegt (z.B. MSM-FP-5: als inaktiv markiert, aber
        // 180 Stk./Monat echter Absatz und -28 Stk. Bestand). Die Entscheidung
        // läuft stattdessen komplett über die tatsächliche Verkaufshistorie:
        // ohne Absatz im Zeitraum wird targetStk/rawNeed automatisch 0 und die
        // SKU taucht in der sichtbaren Liste (fbmLines, gefiltert auf
        // prodNeed > 0) ohnehin nicht auf — ganz ohne das Active-Flag zu brauchen.
        if (!art) continue;

        const sd         = shopifyDemand[sku] || { direct: 0, bundles: {} };
        const bundleUnits = Object.values(sd.bundles).reduce((s, b) => s + b.baseUnits, 0);
        const totalUnits  = sd.direct + bundleUnits;
        const velocityPW  = weeks > 0 ? totalUnits / weeks : 0;
        // Tempo-Klasse vor der Zielmenge berechnet (David-Vorgabe 29.11.2026):
        // Schnelldreher bekommen die FBM-Lagerartikel-Zielreichweite, Mittel-/
        // Langsamdreher die eigene, bewusst niedrigere Ad-hoc-Zielreichweite
        // (Default 0 — kein Vorrat, nur zum konkreten Kundenauftrag). Eine
        // individuelle SKU-Ausnahme (sku-targets.json) geht in jedem Fall vor.
        const tierFallbackWeeks = velocityPW >= minVelocityForStock ? targetWeeks : adHocFbmTargetWeeks;
        const targetStk   = Math.ceil(velocityPW * targetWeeksFor(sku, tierFallbackWeeks));
        const current     = mainAvailOf(sku);
        // Die freie (nicht kundengebundene) Restmenge offener MOs deckt einen
        // Teil des Bedarfs bereits ab — ohne das würde ein erneuter Wochenlauf
        // dieselbe Menge nochmal vorschlagen. Kundengebundene Mengen zählen
        // hier NICHT mit (siehe moOpenQtyGeneralOf oben, Begründung dort).
        const moQtyGeneral = moOpenQtyGeneralOf(sku);
        const moQtyCo      = moOpenQtyCoOf(sku);
        // Math.ceil: current/moQtyGeneral können bei MRPeasy fractional sein
        // (Korrekturbuchungen/Teilmengen) — Stückzahlen bleiben ganzzahlig.
        const rawNeed      = Math.ceil(Math.max(0, targetStk - current - moQtyGeneral));
        const lotSize     = sackKg > 0 && art.weightKg > 0
          ? Math.ceil(sackKg * 1000 / (art.weightKg * 1000))
          : 1;
        const reichweiteWochen = velocityPW > 0 ? +(current / velocityPW).toFixed(1) : null;
        // Tempo-Klassen: Schnelldreher kommen in den wöchentlichen
        // Produktionsbacklog, Mittel-/Langsamdreher bleiben rein Ad-hoc (siehe
        // bestehende Tagesgeschäft-Skills) — hier nur zur Einordnung/Anzeige,
        // keine Mengen-Logik mehr daran gekoppelt.
        const tier = velocityPW >= minVelocityForStock ? 'schnelldreher'
          : velocityPW >= adHocMaxVelocity ? 'mitteldreher' : 'langsamdreher';

        fbmProduction.push({
          sku,
          size:            sz,
          name:            art.name,
          active:          art.active,
          abfuellklasse:   art.abfuellklasse || '',
          weightKg:        art.weightKg || 0,
          velocityPW:      +velocityPW.toFixed(2),
          current,
          expiredStk:      mainExpiredOf(sku),
          blockedStk:      mainBlockedOf(sku),
          target:          targetStk,
          moOpenQtyGeneral: moQtyGeneral,
          moOpenQtyCo:      moQtyCo,
          rawNeed,
          lotSize,
          // Kein Sack-Runden mehr: es wird exakt der berechnete Bedarf
          // produziert, nicht auf volle Rohware-Säcke aufgerundet. Überschuss
          // eines angebrochenen Sacks bleibt im Rohwarenpool liegen (s.o.).
          prodNeed:        rawNeed,
          tier,
          isActiveStock:   tier === 'schnelldreher',
          hatOffeneMo:     moQtyGeneral > 0 || moQtyCo > 0,
          hatKundenauftrag: moQtyCo > 0,
          // Füllstunden sind reine Orientierungsgröße für den Produktionsmit-
          // arbeiter (kein Kapazitäts-/Zeitlimit) — siehe Produktionsbacklog.
          fuellstunden:    art.fuellrateProStunde > 0 ? +(rawNeed / art.fuellrateProStunde).toFixed(2) : null,
          reichweiteWochen,
          fuellrateProStunde: art.fuellrateProStunde || 0,
        });
      }

      // Nur Schnelldreher (+ CO-gebundene Mittel-/Langsamdreher) treiben diese
      // Woche echten Einkauf/Demontage — reiner theoretischer Ad-hoc-Bedarf
      // (Mittel-/Langsamdreher ohne Kundenauftrag) wird nur produziert, WENN
      // ein konkreter Auftrag kommt, nicht vorsorglich. Ohne diese Trennung
      // würde z.B. ein winziger theoretischer Bedarf von 2kg einen ganzen
      // -9-Sack oder eine Fertigware-Demontage auslösen (siehe Rückmeldung).
      // "Produzieren FBM" (Excel/UI) zeigt weiterhin ALLE Größen informativ.
      const backlogRelevant = p => p.tier === 'schnelldreher' || p.hatKundenauftrag;
      const totalFbmKg           = fbmProduction.filter(backlogRelevant).reduce((s, p) => s + p.prodNeed * p.weightKg, 0);
      const totalFbmKgTheoretisch = fbmProduction.filter(p => !backlogRelevant(p)).reduce((s, p) => s + p.prodNeed * p.weightKg, 0);

      // FBA — alle Gebindegrößen (-1 bis -5) berücksichtigen, nicht nur -5
      const fbaResults = [];
      let totalFbaKg = 0;

      for (const sz of sizes) {
        const fbaSku  = prefix + '-' + sz + '-FBA';
        const fbaItem = fbaItems[fbaSku];
        if (!fbaItem) continue;

        const primarySku   = prefix + '-' + sz;
        const art          = artItems[primarySku];
        const mainAvail    = mainAvailOf(primarySku);
        // Kein gepflegter Mindestbestand in MRPeasy (minQty=0)? Dann NICHT den
        // kompletten Main-Bestand als "Überbestand" für FBA freigeben — das würde
        // den FBM/Shopify-Sicherheitspuffer leerräumen. Stattdessen Fallback:
        // FBM_MIN_FALLBACK_WEEKS Wochen eigener FBM-Verkaufsrate als Mindestreserve.
        const fbmProd5     = fbmProduction.find(p => p.sku === primarySku);
        const fbmFallbackMin = fbmProd5 ? fbmProd5.velocityPW * FBM_MIN_FALLBACK_WEEKS : 0;
        const fbmMinQty    = art && art.minQty > 0 ? art.minQty : fbmFallbackMin;
        // Main-Bestand oberhalb des FBM-Sicherheitspuffers ist sofort FBA-
        // versandfertig — das FNSKU-Label sitzt schon seit der Produktion drauf,
        // es gibt kein separates Transit-/Umlagerungs-Zwischenlager mehr.
        const sendableNow = Math.max(0, mainAvail - fbmMinQty);
        // Höherer Wert aus Sellerboards eigener Empfehlung, Amazons offiziellem
        // Ship-In-Vorschlag UND der eigenen konfigurierten Ziel-Reichweite
        // (fbaTargetDays, David-Vorgabe 29.11.2026) als Sicherheits-Untergrenze
        // — greift nur, wenn Sellerboard/Amazon niedriger liegen als unser
        // eigener Zielwert, ersetzt deren Empfehlung aber nie nach unten hin.
        const fbaTargetFloor = (fbaItem.velocity || 0) * fbaTargetDays;
        const recommendation = Math.max(fbaItem.recommendedReorder || 0, fbaItem.recommendedShipIn || 0, fbaTargetFloor);
        const trData       = inTransit[fbaSku] || { shipped: 0, received: 0 };
        const enRoute      = Math.max(0, (trData.shipped || 0) - (trData.received || 0));
        const atFba        = (fbaItem.fbaStock || 0) + (fbaItem.fbaReserved || 0);
        const effRec       = Math.max(0, recommendation - atFba - enRoute);
        // Die freie Restmenge offener MOs (moOpenQtyGeneralOf, ohne kunden-
        // gebundene Mengen) deckt einen Teil des FBA-Bedarfs schon ab — aber
        // nur der Teil, den nicht schon die FBM-Lücke dieser SKU oben ver-
        // braucht hat (David-Vorgabe 16.12.2026: offene Produktionsmengen
        // nicht doppelt verrechnen; vorher wurde dieselbe MO-Menge FBM UND FBA
        // voll gutgeschrieben). Der von FBA genutzte Teil wird unten bei der
        // FBM-Nachkorrektur wieder abgezogen (fbaMoGenutztBySku).
        const fbmLueckeVorFba = fbmProd5 ? Math.max(0, fbmProd5.target - fbmProd5.current) : 0;
        const moRestFuerFba   = Math.max(0, moOpenQtyGeneralOf(primarySku) - fbmLueckeVorFba);
        const effRecNetted = Math.max(0, effRec - moRestFuerFba);
        const moGenutztFba = Math.min(moRestFuerFba, effRec);
        // Ganzzahlig: sendNow abgerundet (nie mehr versenden als sicher auf
        // Lager ist), newProd deckt den Rest danach ab (ggf. 1 Stk. mehr).
        const sendNow      = Math.floor(Math.min(sendableNow, effRecNetted));
        const newProd      = Math.ceil(Math.max(0, effRecNetted - sendNow));

        // Dringend = es muss noch produziert werden UND Amazons eigener Bestand
        // reicht nur noch für < 21 Tage (gleiche Schwelle wie die Lagerampel
        // in der Versand-Tabelle).
        const urgent = newProd > 0 && fbaItem.daysLeft > 0 && fbaItem.daysLeft < 21;

        totalFbaKg += newProd * (art ? (art.weightKg || 1) : 1);

        fbaResults.push({
          size:           sz,
          skuFba:         fbaSku,
          skuBase:        primarySku,
          fbaStock:       fbaItem.fbaStock || 0,
          fbaReserved:    fbaItem.fbaReserved || 0,
          fbaDaysLeft:    fbaItem.daysLeft || 0,
          fbaVelocity:    fbaItem.velocity || 0,
          enRoute,
          atFba,
          mainAvail,
          mainExpiredStk: mainExpiredOf(primarySku),
          mainBlockedStk: mainBlockedOf(primarySku),
          sendableNow,
          recommendedReorder: fbaItem.recommendedReorder || 0,
          recommendedShipIn:  fbaItem.recommendedShipIn || 0,
          fbaTargetFloor: +fbaTargetFloor.toFixed(1),
          recommendation,
          effRec,
          sendNow,
          newProd,
          moGenutztFba,
          urgent,
          fbmMinQty:    +fbmMinQty.toFixed(1),
          fbmMinSource: art && art.minQty > 0 ? 'mrpeasy' : 'fallback',
        });
      }

      // Primärer Eintrag für familienweite Ansichten (Reichweiten-Übersicht etc.):
      // bevorzugt die 1kg-Variante (-5), sonst die erste gefundene Größe.
      const fbaResult = fbaResults.find(f => f.size === '5') || fbaResults[0] || null;

      // Fertigwarendemontage vor Neueinkauf prüfen (Stufe 3 der Entscheidungs-
      // reihenfolge: 1. lose Rohware, 2. geschlossene -9-Säcke, 3. Fertigware
      // mit Überreichweite, 4. rechtzeitig eintreffende Bestellungen, 5. erst
      // dann neu einkaufen). Eine andere Packungsgröße derselben Familie gilt
      // als POTENZIELL demontierbarer Überbestand, wenn:
      //  - ihre Reichweite > 12 Wochen beträgt (bei 0 Absatz in der
      //    Forecast-Periode gilt automatisch der komplette freie Bestand,
      //    da reichweite dann unendlich ist),
      //  - danach mindestens 8 Wochen Reichweite stehen bleiben,
      //  - die Charge laut Lot-Import noch mindestens MHD_EXTEND_MONTHS
      //    Rest-MHD hat,
      //  - der Anteil, der schon für FBA-Versand vorgesehen ist (sendNow),
      //    ausgeschlossen bleibt — sonst würde derselbe Bestand doppelt
      //    eingeplant (FBA-Versand UND Demontage gleichzeitig).
      // "Verfügbar" (current/verfuegbar) ist in MRPeasy bereits ohne reservierte
      // Bestände. Die eigentliche Ausführung bleibt Sache der bestehenden
      // Skills (umpacken-bei-fehlender-rohware, ersatz-kleinere-gebinde) —
      // hier nur Menge und Quelle, als einzige Berechnungsgrundlage dafür
      // (keine redundante zweite Regel in den Tagesgeschäft-Skills pflegen).
      const fwDemontageCutoff = new Date(today);
      fwDemontageCutoff.setDate(fwDemontageCutoff.getDate() + MHD_EXTEND_MONTHS * 30.44);
      const fbaSendNowBySku = {};
      const fbaMoGenutztBySku = {};
      for (const x of fbaResults) { fbaSendNowBySku[x.skuBase] = x.sendNow; fbaMoGenutztBySku[x.skuBase] = x.moGenutztFba || 0; }

      // FBM-Produktionsbedarf gegen den FBA-Versand dieser Woche nachkorrigieren
      // (David-Vorgabe 28.11.2026): Die FBM-Schleife oben lief VOR der FBA-
      // Schleife und kannte "sendNow" noch nicht — ohne diese Korrektur könnte
      // derselbe physische Bestand gleichzeitig als "deckt den FBM-Bedarf" UND
      // als "geht an FBA" ausgewiesen werden. Nur `current` selbst bleibt die
      // rohe Schnappschuss-Zahl (die braucht z.B. die Fertigwarendemontage
      // weiter oben unverändert für ihre eigene, bereits korrekte Subtraktion)
      // — rawNeed/prodNeed/Füllstunden/Reichweite werden auf den tatsächlich
      // für FBM verbleibenden Bestand umgerechnet. Gleiches gilt für die freie
      // MO-Restmenge: der schon dem FBA-Bedarf gutgeschriebene Teil
      // (fbaMoGenutztBySku) steht FBM nicht noch einmal zur Verfügung.
      for (const p of fbmProduction) {
        const fbaReserviert = fbaSendNowBySku[p.sku] || 0;
        if (fbaReserviert <= 0) continue;
        const currentAfterFba = Math.max(0, p.current - fbaReserviert);
        p.currentAfterFba = currentAfterFba;
        const moFreiFuerFbm = Math.max(0, p.moOpenQtyGeneral - (fbaMoGenutztBySku[p.sku] || 0));
        p.rawNeed = Math.ceil(Math.max(0, p.target - currentAfterFba - moFreiFuerFbm));
        p.prodNeed = p.rawNeed;
        p.fuellstunden = p.fuellrateProStunde > 0 ? +(p.rawNeed / p.fuellrateProStunde).toFixed(2) : null;
        p.reichweiteWochen = p.velocityPW > 0 ? +(currentAfterFba / p.velocityPW).toFixed(1) : null;
      }

      // Nur der POTENZIELLE Überbestand (ganze Beutel, abgerundet — ein
      // angebrochener Beutel ist kein ausführbarer Arbeitsauftrag). Ob und wie
      // viel davon diese Woche TATSÄCHLICH demontiert wird, entscheidet erst
      // der Abgleich mit dem echten Rohware-Bedarf weiter unten (Stufe 1+2
      // zuerst, danach so wenig verschiedene SKUs wie möglich anbrechen statt
      // vorsorglich über alle Überbestände zu verteilen).
      const fertigwareUeberbestand = [];
      for (const p of fbmProduction) {
        const fbaReserviert = fbaSendNowBySku[p.sku] || 0;
        const frei = Math.max(0, p.current - fbaReserviert);
        if (frei <= 0) continue;

        const reichweite = p.velocityPW > 0 ? frei / p.velocityPW : Infinity;
        if (reichweite <= FW_DEMONTAGE_MIN_WOCHEN) continue;

        const schutzStk  = p.velocityPW * FW_DEMONTAGE_SCHUTZ_WOCHEN;
        const surplusStk = Math.max(0, frei - schutzStk);
        if (surplusStk <= 0) continue;

        const validLots = (lotsBySku[p.sku] || []).filter(l => !isLotExpired(l, today) && !isLotBlocked(l));
        const eligibleStk = validLots.reduce((s, l) => {
          const mhd = parseDeDate(l.verfallsdatum);
          return (mhd && mhd >= fwDemontageCutoff) ? s + (l.verfuegbar || 0) : s;
        }, 0);
        const stk = Math.floor(Math.min(surplusStk, eligibleStk)); // ganze Beutel
        if (stk <= 0) continue;

        fertigwareUeberbestand.push({ sku: p.sku, stk, weightKg: p.weightKg, kg: +(stk * p.weightKg).toFixed(1) });
      }
      const fertigwareUeberbestandKg = +fertigwareUeberbestand.reduce((s, d) => s + d.kg, 0).toFixed(1);

      // Tatsächlich zu demontieren: nur so viel wie nach Stufe 1 (lose Rohware)
      // und Stufe 2 (-9-Säcke) noch fehlt — und davon möglichst wenige
      // verschiedene SKUs anbrechen (größter Überbestand zuerst), statt
      // vorsorglich von allen ein bisschen zu nehmen. Ganze Beutel, kein Rest.
      const prodKgVorEinkauf      = totalFbmKg + totalFbaKg + direct9KgEffective;
      const benoetigtNachPoolUnd9 = Math.max(0, prodKgVorEinkauf - poolKgForBuy);
      let restBedarfKg = benoetigtNachPoolUnd9;
      const fertigwareDemontage = [];
      for (const d of [...fertigwareUeberbestand].sort((a, b) => b.kg - a.kg)) {
        if (restBedarfKg <= 0) break;
        const stkNoetig = Math.min(d.stk, Math.ceil(restBedarfKg / d.weightKg));
        if (stkNoetig <= 0) continue;
        const kg = +(stkNoetig * d.weightKg).toFixed(1);
        fertigwareDemontage.push({ sku: d.sku, stk: stkNoetig, kg });
        restBedarfKg -= kg;
      }
      const umpackbarKg = +fertigwareDemontage.reduce((s, d) => s + d.kg, 0).toFixed(1);

      // Einkauf — offene Bestellungen (Bestellt/Neue Bestellung/Verschickt) abziehen.
      // PO-Matching läuft auf zwei Keys: die AXY-Rohware-Nr. (Alt-Bestellungen aus
      // der Zeit vor der Umstellung, die noch offen sein können) und die -9-SKU
      // (Einkauf läuft jetzt direkt darauf). Kein Stichtag nötig — sobald keine
      // AXY-POs mehr offen sind, liefert der erste Lookup dauerhaft nichts mehr.
      const totalProdKg   = totalFbmKg + totalFbaKg + direct9KgEffective;
      const poEntryAxy    = poIncoming[rohInfo.rohwareNr] || null;
      const poEntry9      = poIncoming[sack9Sku]          || null;
      const incomingKg    = (poEntryAxy ? poEntryAxy.totalKg : 0) + (poEntry9 ? poEntry9.totalKg : 0);
      const incomingOrders = [...(poEntryAxy ? poEntryAxy.orders : []), ...(poEntry9 ? poEntry9.orders : [])];
      const hasOverdue    = !!((poEntryAxy && poEntryAxy.hasOverdue) || (poEntry9 && poEntry9.hasOverdue));
      // Frühestes Lieferdatum unter den offenen Bestellungen — Grundlage für
      // den Liefertermin-Check unten (David-Vorgabe 28.11.2026: eine Bestellung
      // kann die Menge rechnerisch decken und trotzdem zu spät kommen).
      const naechsteLieferung = incomingOrders
        .map(o => parseDeDate(o.liefdat))
        .filter(d => d !== null)
        .sort((a, b) => a - b)[0] || null;
      const tageBisNaechsterLieferung = naechsteLieferung !== null
        ? Math.round((naechsteLieferung - today) / (1000 * 60 * 60 * 24)) : null;
      const buyKg        = Math.max(0, totalProdKg - poolKgForBuy - umpackbarKg);
      const stillToBuyKg = Math.max(0, buyKg - incomingKg);
      const buySacks     = buyKg       > 0 ? Math.ceil(buyKg       / sackKg) : 0;
      const stillBuySacks = stillToBuyKg > 0 ? Math.ceil(stillToBuyKg / sackKg) : 0;

      // Wie viele -9-Säcke müssen dafür tatsächlich demontiert werden? Lose
      // Rohware (partialRawKg) wird zuerst verbraucht, der Rest kommt aus dem
      // übrig gebliebenen -9-Bestand (leftoverUnits9) — nur dieser Teil
      // braucht eine neue Demontage-MO (für den Cowork-Export, Abschnitt E).
      const ausGrossgebindeKg = Math.max(0, Math.min(totalProdKg, poolKgForBuy) - partialRawKg);
      const demontageSaecke   = sackKg > 0 ? Math.ceil(Math.min(ausGrossgebindeKg, leftoverUnits9 * sackKg) / sackKg) : 0;

      // Effektive Ziel-Reichweite: der globale Default (Lead Time + Slotting +
      // Produktion + Puffer) gilt nur als Untergrenze — hat die Rohware-
      // Artikelnummer eine gepflegte, längere Lieferzeit, zählt die (plus
      // kleiner Produktions-/Slotting-Puffer von 5 Tagen). Eine explizite
      // individuelle Ausnahme (sku-targets.json, Feld targetDays auf der
      // Rohware-Artikelnr.) geht beiden vor — für echte Ausnahmefälle, nicht
      // nur Lieferzeit-getriebene Verlängerung.
      const rohwareOverrideDays = targetDaysOverrideFor(rohInfo.rohwareNr);
      const effektiveRohwareTargetDays = rohwareOverrideDays || Math.max(
        rohwareTargetDays,
        rawArt && rawArt.leadTimeDays > 0 ? rawArt.leadTimeDays + 5 : 0
      );

      // Rohware-Reichweite: wie viele Tage hält der aktuelle Pool bei der
      // Ø-Verbrauchsrate aus dem Forecast-Zeitraum? Unter effektiveRohwareTargetDays
      // ist Nachbestellen dringend — unabhängig davon, wie groß der Gesamtbedarf
      // über den vollen Zeitraum ist.
      const avgKgPerDay = days > 0 ? totalProdKg / days : 0;
      const rohwareReichweiteTage = avgKgPerDay > 0 ? +(poolKg / avgKgPerDay).toFixed(1) : null;
      const rohwareUrgent = stillBuySacks > 0 && rohwareReichweiteTage !== null && rohwareReichweiteTage < effektiveRohwareTargetDays;
      // Liefertermin-Lücke trotz ausreichend bestellter Menge (David-Vorgabe
      // 28.11.2026): stillBuySacks kann 0 sein, weil eine offene Bestellung
      // die Menge rechnerisch deckt — kommt sie aber erst NACH dem Tag, an
      // dem der Pool leer ist, entsteht trotzdem eine Produktionslücke.
      const lieferengpassTrotzBestellung = stillBuySacks <= 0
        && incomingKg > 0
        && rohwareReichweiteTage !== null
        && tageBisNaechsterLieferung !== null
        && rohwareReichweiteTage < tageBisNaechsterLieferung;
      // Pool (lose Rohware + -9 Gebinde) ist komplett leer — unabhängig davon, ob
      // aktuell ein Produktionsbedarf berechnet wurde (der Downstream-Bestand kann
      // die Lücke gerade noch überdecken). Ohne Lagerpuffer entsteht bei der
      // nächsten Produktion eine Lieferzeit-Lücke, daher separat sichtbar machen.
      const poolEmpty = poolKg <= 0 && (fbmProduction.length > 0 || rawNeed9 > 0);

      // ─── Eimer-Nachfüllliste (Etappe 2, David-Vorgabe 28.11.2026) ───────────
      // Eimer + zugehöriger geöffneter Nachfüllsack = ein gemeinsamer
      // logischer Bestand (partialRawKg deckt genau das ab: lose Rohware
      // abzüglich voller, noch ungeöffneter -9-Chargen). Zielbestand = Ad-hoc-
      // Verbrauchsrate (totalFbmKgTheoretisch, bereits der theoretische, nicht
      // backlog-relevante Bedarf) × Anbruch-Zielreichweite (anbruchTargetWeeksFor,
      // Default 14 Tage). Ein bereits erwarteter Zulauf mindert die Dringlichkeit
      // (bis zur Höhe des Zielbestands). Unnötige Sacköffnungen vermeiden: erst
      // ab einem spürbaren Anteil eines ganzen Sacks (>20%) tatsächlich zum
      // Anbrechen vorschlagen, sonst reicht der Eimer noch knapp.
      const adHocVerbrauchProWoche = weeks > 0 ? totalFbmKgTheoretisch / weeks : 0;
      const eimerZielKg  = adHocVerbrauchProWoche * anbruchTargetWeeksFor(rohInfo.rohwareNr);
      const eimerBestandKg = partialRawKg;
      const eimerLueckeKg  = Math.max(0, eimerZielKg - eimerBestandKg - Math.min(incomingKg, eimerZielKg));
      // Die 20%-Schwelle gilt nur für den rein theoretischen Ad-hoc-Puffer —
      // sie darf nie einen konkreten Kundenauftrag verzögern (David-Vorgabe
      // 28.11.2026). Ein Kundenauftrag läuft ohnehin schon über den
      // Produktionsbacklog/Einkauf (backlogRelevant, kein 20%-Gate dort) und
      // zieht hier zusätzlich zur Sicherheit die Schwelle ganz heran.
      const hatKonkreteKundenauftraege = fbmProduction.some(p => p.hatKundenauftrag);
      const eimerSackOeffnen = sackKg > 0 && (eimerLueckeKg > 0.2 * sackKg || (hatKonkreteKundenauftraege && eimerLueckeKg > 0));

      families.push({
        familyKey:   prefix,
        rohwareNr:   rohInfo.rohwareNr,
        rohwareName: rohInfo.rohwareName,
        sack9Sku,
        sack9Stock:  pool9Stk,
        sackKg,
        rawKg:       +rawKg.toFixed(1),
        poolKg:      +poolKg.toFixed(1),
        fullWeightUnits: fullWeightUnits,
        fullWeightKg:    +fullWeightKg.toFixed(1),
        direct9:     {
          velocityPW: +velocityPW9.toFixed(2),
          current:    pool9Stk,
          currentEquiv: pool9StkEquiv,
          target:     targetStk9,
          rawNeed:    rawNeed9,
          kg:         +direct9Kg.toFixed(1),
          // Standardmäßig kein prognostizierter B2B-Puffer — nur freigegebene
          // Rohstoffe (siehe /api/b2b-freigabe) zählen zum Einkauf/Demontage.
          forecastrelevant: direct9Freigegeben,
          kgEffektiv: +direct9KgEffective.toFixed(1),
        },
        fbmProduction,
        fba:         fbaResult,
        fbaAll:      fbaResults,
        einkauf: {
          totalFbmKg:   +totalFbmKg.toFixed(1),
          totalFbmKgTheoretisch: +totalFbmKgTheoretisch.toFixed(1),
          totalFbaKg:   +totalFbaKg.toFixed(1),
          direct9Kg:    +direct9KgEffective.toFixed(1),
          direct9KgTheoretisch: +direct9Kg.toFixed(1),
          totalProdKg:  +totalProdKg.toFixed(1),
          poolKg:       +poolKg.toFixed(1),
          poolExpiredKg,
          poolBlockedKg,
          // Potenziell demontierbarer Überbestand (alle Größen, die die Regeln
          // erfüllen) vs. tatsächlich vorgeschlagene Demontage (nur so viel wie
          // diese Woche gebraucht wird) — bewusst getrennt ausgewiesen.
          fertigwareUeberbestand,
          fertigwareUeberbestandKg,
          umpackbarKg:  +umpackbarKg.toFixed(1),
          fertigwareDemontage,
          demontageSaecke,
          buyKg:        +buyKg.toFixed(1),
          buySacks,
          incomingKg:   +incomingKg.toFixed(1),
          incomingOrders,
          hasOverdue,
          tageBisNaechsterLieferung,
          stillToBuyKg: +stillToBuyKg.toFixed(1),
          stillBuySacks,
          rohwareReichweiteTage,
          effektiveRohwareTargetDays,
          rohwareUrgent,
          lieferengpassTrotzBestellung,
          poolEmpty,
        },
        eimer: {
          adHocVerbrauchProWocheKg: +adHocVerbrauchProWoche.toFixed(2),
          zielKg:    +eimerZielKg.toFixed(1),
          bestandKg: +eimerBestandKg.toFixed(1),
          lueckeKg:  +eimerLueckeKg.toFixed(1),
          sackOeffnen: eimerSackOeffnen,
        },
      });
    }

    // Sortierung: 1) FBA zu senden (sofort möglich), 2) unter Familien mit
    // Kaufbedarf die kürzeste Rohware-Reichweite zuerst (dringendste zuerst,
    // nicht die größte Menge), 3) Menge als Tie-Breaker, 4) FBM-Produktion.
    families.sort((a, b) => {
      const aFbaSend = a.fbaAll.some(f => f.sendNow > 0) ? 1 : 0;
      const bFbaSend = b.fbaAll.some(f => f.sendNow > 0) ? 1 : 0;
      if (bFbaSend !== aFbaSend) return bFbaSend - aFbaSend;

      const aHasNeed = a.einkauf.stillBuySacks > 0;
      const bHasNeed = b.einkauf.stillBuySacks > 0;
      if (aHasNeed || bHasNeed) {
        const aRw = aHasNeed ? (a.einkauf.rohwareReichweiteTage ?? Infinity) : Infinity;
        const bRw = bHasNeed ? (b.einkauf.rohwareReichweiteTage ?? Infinity) : Infinity;
        if (aRw !== bRw) return aRw - bRw;
      }

      if (b.einkauf.buySacks !== a.einkauf.buySacks) return b.einkauf.buySacks - a.einkauf.buySacks;
      const aTotalProd = a.fbmProduction.reduce((s, p) => s + p.prodNeed, 0);
      const bTotalProd = b.fbmProduction.reduce((s, p) => s + p.prodNeed, 0);
      return bTotalProd - aTotalProd;
    });

    // ─── Produktionsbacklog ──────────────────────────────────────────────────
    // Eine priorisierte Liste statt einer Dienstag/Donnerstag-Kapazitätsplanung
    // — der Produktionsmitarbeiter arbeitet sie über beide Tage ab, so viel wie
    // er schafft. Füllstunden sind reine Orientierung, keine Kapazitätsgrenze.
    // Mittel-/Langsamdreher ohne Kundenauftragsbezug tauchen hier bewusst nicht
    // auf — die bleiben rein Ad-hoc über die bestehenden Tagesgeschäft-Skills.
    const produktionsbacklog = [];
    for (const f of families) {
      for (const p of f.fbmProduction) {
        const istSchnelldreher = p.tier === 'schnelldreher';
        const hatNeuenBedarf   = p.prodNeed > 0;
        if (!istSchnelldreher && !p.hatKundenauftrag) continue;
        if (!hatNeuenBedarf && !p.hatKundenauftrag) continue;

        // Ein bestehender kundengebundener MO (von Knopf ① angelegt) darf
        // keine zusätzliche Lagerproduktion/Priorität auslösen (David-Vorgabe
        // 16.12.2026): Schnelldreher laufen immer über die normale
        // Zielreichweiten-Regel — deren Menge hängt ohnehin nicht von
        // hatKundenauftrag ab (s. rawNeed oben), nur Prioritaet/Label dürfen
        // nicht fälschlich auf "Kundenauftrag" springen. Nur echte Ad-hoc-
        // Artikel (kein Lagerpuffer, adHocFbmTargetWeeks=0 => neuAnzulegenStk
        // bleibt 0) zeigen bei offenem Kundenauftrag weiterhin Prioritaet 1 —
        // reine Sichtbarkeit/Anrechnung des bestehenden MOs, kein Mengen-Effekt.
        const kritischeReichweite = p.reichweiteWochen !== null && p.reichweiteWochen < targetWeeksFor(p.sku);
        const prioritaet = istSchnelldreher
          ? (kritischeReichweite ? 2 : 4)
          : (p.hatKundenauftrag ? 1 : 4);

        // bereitsOffenStk/offeneMoNummern = kundengebundene Menge in schon
        // angelegten MOs — NICHT erneut anlegen (siehe Rückmeldung); deren
        // freie Restmenge ist bereits in prodNeed abgezogen. neuAnzulegenStk ist davon
        // unabhängig der tatsächliche, noch fehlende Produktionsbedarf
        // (rawNeed berücksichtigt moOpenQtyCo bewusst nicht, s.o. bei dessen
        // Berechnung) — beide Zahlen bleiben getrennt sichtbar, damit der
        // Cowork-Lauf pro Teilmenge weiß, was zu tun ist.
        const bereitsOffenStk = p.moOpenQtyCo;
        const offeneMoNummern = moOrdersOf(p.sku).filter(o => o.co).map(o => o.moNr);
        const neuAnzulegenStk = p.prodNeed;
        if (bereitsOffenStk <= 0 && neuAnzulegenStk <= 0) continue;

        produktionsbacklog.push({
          prioritaet,
          familyKey:    f.familyKey,
          rohwareNr:    f.rohwareNr,
          rohwareName:  f.rohwareName,
          sku:          p.sku,
          bereitsOffenStk,
          offeneMoNummern,
          neuAnzulegenStk,
          weightKg:     p.weightKg || 0,
          fuellrateProStunde: p.fuellrateProStunde || 0,
          zweck:        istSchnelldreher ? 'Zielreichweite' : (p.hatKundenauftrag ? 'Kundenauftrag' : 'Zielreichweite'),
        });
      }
      // FBA-Neuproduktion gehört komplett in den Backlog, nicht nur die
      // dringenden Fälle — sonst fehlt sichtbarer Produktionsbedarf.
      // Dringend (Amazon-Reichweite < 21 Tage) = Priorität 3, alles andere
      // zusammen mit der übrigen Zielreichweiten-Produktion = Priorität 4.
      // Kein bereitsOffenStk-Konzept für FBA (keine CO-Zuordnung möglich).
      for (const x of f.fbaAll) {
        if (x.newProd > 0) {
          const fbmMatch = f.fbmProduction.find(p => p.sku === x.skuBase);
          const fbaArt   = artItems[x.skuBase];
          produktionsbacklog.push({
            prioritaet:   x.urgent ? 3 : 4,
            familyKey:    f.familyKey,
            rohwareNr:    f.rohwareNr,
            rohwareName:  f.rohwareName,
            sku:          x.skuBase,
            bereitsOffenStk: 0,
            offeneMoNummern: [],
            neuAnzulegenStk: x.newProd,
            weightKg:     fbmMatch ? (fbmMatch.weightKg || 0) : (fbaArt ? (fbaArt.weightKg || 0) : 0),
            fuellrateProStunde: fbmMatch ? (fbmMatch.fuellrateProStunde || 0) : 0,
            zweck:        x.urgent ? 'FBA-Nachschub dringend' : 'FBA-Nachschub',
          });
        }
      }
    }

    // Lokaler und FBA-Bedarf derselben SKU zu EINEM Arbeitsauftrag zusammen-
    // fassen (nicht zwei MOs für dieselbe Größe anlegen) — sonst entstehen
    // zwei Backlog-Zeilen mit identischer Maßnahmen-ID (gleiche SKU), wie in
    // der Rückmeldung aufgefallen. Priorität = die höchste (kleinste Zahl)
    // unter den zusammengefassten Gründen; Füllstunden aus neuAnzulegenStk
    // neu berechnet statt addiert (gleiche Füllrate je SKU) — bereitsOffenStk
    // braucht keine Füllstunden, die MO läuft ja schon.
    const mergedBySku = new Map();
    for (const b of produktionsbacklog) {
      const key = b.familyKey + '|' + b.sku;
      if (!mergedBySku.has(key)) {
        mergedBySku.set(key, { ...b, zweckSet: new Set([b.zweck]), moNrSet: new Set(b.offeneMoNummern) });
      } else {
        const m = mergedBySku.get(key);
        m.bereitsOffenStk += b.bereitsOffenStk;
        m.neuAnzulegenStk += b.neuAnzulegenStk;
        m.prioritaet = Math.min(m.prioritaet, b.prioritaet);
        m.zweckSet.add(b.zweck);
        b.offeneMoNummern.forEach(nr => m.moNrSet.add(nr));
        if (!m.fuellrateProStunde && b.fuellrateProStunde) m.fuellrateProStunde = b.fuellrateProStunde;
        if (!m.weightKg && b.weightKg) m.weightKg = b.weightKg;
      }
    }
    const produktionsbacklogMerged = [...mergedBySku.values()].map(m => ({
      prioritaet:   m.prioritaet,
      familyKey:    m.familyKey,
      rohwareNr:    m.rohwareNr,
      rohwareName:  m.rohwareName,
      sku:          m.sku,
      bereitsOffenStk: m.bereitsOffenStk,
      offeneMoNummern: [...m.moNrSet],
      neuAnzulegenStk: m.neuAnzulegenStk,
      weightKg:     m.weightKg || 0,
      menge:        m.bereitsOffenStk + m.neuAnzulegenStk,
      fuellstunden: m.fuellrateProStunde > 0 ? +(m.neuAnzulegenStk / m.fuellrateProStunde).toFixed(2) : null,
      zweck:        [...m.zweckSet].join(' + '),
    }));
    produktionsbacklogMerged.sort((a, b) => (a.prioritaet - b.prioritaet) || a.familyKey.localeCompare(b.familyKey));

    // ─── Materialverfügbarkeit im Produktionsbacklog (David-Vorgabe 09.12.2026) ──
    // Reicht die TATSÄCHLICH vorhandene Rohware (f.poolKg — lose A-Rohware +
    // freie, demontierbare -9-Originalgebinde, OHNE erwarteten Wareneingang,
    // siehe dortige Berechnung) für die neu anzulegenden Mengen? Allokation in
    // der bereits bestehenden Prioritätsreihenfolge (Kundenauftrag zuerst),
    // ein gemeinsamer, pro A-Rohware fortlaufend abnehmender Pool-Zähler
    // verhindert, dass mehrere Vorschläge dieselbe Rohware doppelt verplanen.
    // Bereits als MO angelegte Mengen (bereitsOffenStk) sind davon unberührt
    // — deren Material ist in MRPeasy schon gegen die jeweilige MO gebucht/
    // reserviert und daher bereits NICHT mehr Teil von "Verfügbar"/poolKg.
    // Rohkilo je Stück = Nettofüllgewicht (weightKg), dieselbe Näherung wie
    // überall sonst in der Einkaufs-/Bedarfsrechnung (keine echte Stückliste
    // im Datenmodell vorhanden) — bewusst keine neue, zweite Umrechnung.
    // Ein Pool je tatsächlicher A-Artikelnummer (David-Vorgabe 16.12.2026):
    // nutzen mehrere Produktfamilien dieselbe A-Rohware (z.B. XANTH-FP und
    // XANTH-PL → A00026), zählt deren lose Rohware nur EINMAL; die freien
    // -9-Originalgebinde aller dieser Familien kommen hinzu. Ohne A-Nummer
    // bleibt es beim Pool der Familie.
    const poolKeyOf = x => x.rohwareNr || ('FAM:' + x.familyKey);
    const rohwarePoolByKey = new Map();
    for (const f of families) {
      const k = poolKeyOf(f);
      const sack9Kg = (f.sack9Stock || 0) * (f.sackKg || 0);
      const r = rohwarePoolByKey.get(k) || { rawKg: f.rawKg || 0, sack9Kg: 0 };
      r.sack9Kg += sack9Kg;
      rohwarePoolByKey.set(k, r);
    }
    const familyIncomingByKey = new Map(families.map(f => [f.familyKey, f.einkauf.incomingKg]));
    const rohwarePoolRemaining = new Map();
    for (const m of produktionsbacklogMerged) {
      const k = poolKeyOf(m);
      if (!rohwarePoolRemaining.has(k)) {
        const r = rohwarePoolByKey.get(k) || { rawKg: 0, sack9Kg: 0 };
        rohwarePoolRemaining.set(k, r.rawKg + r.sack9Kg);
      }
      const remainingBefore = rohwarePoolRemaining.get(k);
      const benoetigteRohwareKg = +(m.neuAnzulegenStk * m.weightKg).toFixed(2);
      const produzierbareKg = Math.max(0, Math.min(benoetigteRohwareKg, remainingBefore));
      const produzierbareStk = m.weightKg > 0 ? Math.min(m.neuAnzulegenStk, Math.floor(produzierbareKg / m.weightKg + 1e-9)) : m.neuAnzulegenStk;
      const nichtProduzierbareStk = Math.max(0, m.neuAnzulegenStk - produzierbareStk);
      rohwarePoolRemaining.set(k, Math.max(0, remainingBefore - produzierbareKg));

      m.geplanterBedarfStk = m.neuAnzulegenStk;
      m.produzierbareStk = produzierbareStk;
      m.nichtProduzierbareStk = nichtProduzierbareStk;
      m.fehlendeRohwareKg = +(nichtProduzierbareStk * m.weightKg).toFixed(2);
      m.erwarteterZulaufKg = +(familyIncomingByKey.get(m.familyKey) || 0).toFixed(1);
      m.wartend = nichtProduzierbareStk > 0;
    }

    // ─── Lieferfähigkeit Sortiment (Abschnitt 4B, David-Vorgabe 28.11.2026) ──
    // Allgemeine Sortiments-Ausnahmeliste, nicht pro Kundenauftrag: eine
    // Rohware-Familie ist nur ein KANDIDAT, wenn der Pool komplett leer ist
    // (poolEmpty) UND kein rechtzeitiger Einkauf im Zulauf ist (kein Zulauf
    // ODER der erwartete Zulauf ist selbst schon überfällig) — Davids Taurin-
    // Beispiel. Fehlende Rohware allein heißt aber NICHT automatisch, dass
    // jede Packungsgröße betroffen ist (David-Vorgabe 28.11.2026): eine Größe
    // mit genug vorhandener, MHD-gültiger Fertigware (bereits über
    // mainAvailOf/reichweiteWochen reservierungs-/MHD-bereinigt) bleibt noch
    // lieferbar und wird NICHT gelistet. Ohne Absatzdaten lässt sich das
    // nicht beurteilen → separat als "nicht bewertbar" ausgewiesen statt
    // stillschweigend auszuschließen. Bewusst keine ATP-Engine: reine
    // Ausnahmeliste aus bereits vorhandenen Reichweiten-/Zulauf-Daten.
    // ─── Eimer-Nachfüllliste (Etappe 2, David-Vorgabe 28.11.2026) ─────────────
    // Wöchentliche Arbeitsliste fürs Lager: welche Eimer diese Woche aus dem
    // zugehörigen Nachfüllsack aufgefüllt werden sollten. Sonntag planen
    // (dieser Lauf), Dienstag auffüllen, Donnerstag bei Bedarf nachlegen —
    // Zeitpunkte sind Sache des Ablaufs/der Skills, hier nur die Mengen.
    const eimerNachfuellliste = families
      .filter(f => f.eimer.sackOeffnen)
      .map(f => ({
        familyKey: f.familyKey,
        rohwareName: f.rohwareName,
        sackSku: f.sack9Sku,
        eimerBestandKg: f.eimer.bestandKg,
        zielKg: f.eimer.zielKg,
        lueckeKg: f.eimer.lueckeKg,
      }));

    const lieferfaehigkeitSortiment = families
      .filter(f => (f.einkauf.poolEmpty && (f.einkauf.incomingKg <= 0 || f.einkauf.hasOverdue))
                || f.einkauf.lieferengpassTrotzBestellung)
      .map(f => {
        const schwelleTage = f.einkauf.effektiveRohwareTargetDays;
        const betroffeneSkus = [];
        const nichtBewertbareSkus = [];
        for (const p of f.fbmProduction) {
          if (p.reichweiteWochen === null) { nichtBewertbareSkus.push(p.sku); continue; }
          if (p.reichweiteWochen * 7 < schwelleTage) betroffeneSkus.push(p.sku);
        }
        for (const x of f.fbaAll) {
          if (!x.fbaDaysLeft || x.fbaDaysLeft <= 0) { nichtBewertbareSkus.push(x.skuBase); continue; }
          if (x.fbaDaysLeft < schwelleTage) betroffeneSkus.push(x.skuBase);
        }
        const grund = f.einkauf.lieferengpassTrotzBestellung
          ? `Rohware reicht nur noch ${f.einkauf.rohwareReichweiteTage} Tage, nächste offene Bestellung kommt erst in ${f.einkauf.tageBisNaechsterLieferung} Tagen`
          : f.einkauf.hasOverdue
            ? 'Rohware-Pool leer, erwarteter Einkauf bereits überfällig'
            : 'Rohware-Pool leer, kein Einkauf im Zulauf';
        return {
          familyKey:   f.familyKey,
          rohwareName: f.rohwareName,
          grund,
          betroffeneSkus:        [...new Set(betroffeneSkus)],
          nichtBewertbareSkus:   [...new Set(nichtBewertbareSkus)].filter(s => !betroffeneSkus.includes(s)),
        };
      })
      // Familie nur ausweisen, wenn mindestens eine Größe tatsächlich gefährdet
      // oder nicht beurteilbar ist — sonst deckt vorhandene Fertigware die
      // fehlende Rohware für alle Größen bereits ab.
      .filter(f => f.betroffeneSkus.length > 0 || f.nichtBewertbareSkus.length > 0);

    // Summary
    const summary = {
      zuVersenden:       families.reduce((s, f) => s + f.fbaAll.reduce((ss, x) => ss + x.sendNow, 0), 0),
      zuProduzierenFba:  families.reduce((s, f) => s + f.fbaAll.reduce((ss, x) => ss + x.newProd, 0), 0),
      zuProduzierenFbm:  families.reduce((s, f) => f.fbmProduction.reduce((ss, p) => ss + p.prodNeed, 0) + s, 0),
      zuEinkaufenKg:     +families.reduce((s, f) => s + f.einkauf.buyKg, 0).toFixed(1),
      zuEinkaufenSaecke: families.reduce((s, f) => s + f.einkauf.buySacks, 0),
      imZulaufKg:        +families.reduce((s, f) => s + f.einkauf.incomingKg, 0).toFixed(1),
      nochKaufenKg:      +families.reduce((s, f) => s + f.einkauf.stillToBuyKg, 0).toFixed(1),
      nochKaufenSaecke:  families.reduce((s, f) => s + f.einkauf.stillBuySacks, 0),
      familienMitBedarf: families.filter(f =>
        f.einkauf.buySacks > 0 ||
        f.fbmProduction.some(p => p.prodNeed > 0) ||
        f.fbaAll.some(x => x.sendNow > 0 || x.newProd > 0)
      ).length,
      ueberfaelligeBestellungen: families.filter(f => f.einkauf.hasOverdue).length,
      rohwareDringend:   families.filter(f => f.einkauf.rohwareUrgent).length,
      lieferengpassTrotzBestellung: families.filter(f => f.einkauf.lieferengpassTrotzBestellung).length,
      rohwarePoolLeer:   families.filter(f => f.einkauf.poolEmpty).length,
      fbaDringend:       families.reduce((s, f) => s + f.fbaAll.filter(x => x.urgent).length, 0),
      sortimentGefaehrdet: lieferfaehigkeitSortiment.length,
    };

    return {
      period:    { days, weeks: +weeks.toFixed(2), targetWeeks: +targetWeeks.toFixed(2), minVelocityForStock, adHocMaxVelocity,
                   rohwareTargetDays, anbruchTargetDays, fbmTargetDays },
      updatedAt: {
        articles: artData.updatedAt || null,
        main:     mainData.updatedAt || null,
        fba:      fbaData.updatedAt || null,
      },
      families,
      produktionsbacklog: produktionsbacklogMerged,
      lieferfaehigkeitSortiment,
      eimerNachfuellliste,
      summary,
    };
}

app.get('/api/wochenplanung', async (req, res) => {
  try {
    const days = parseInt(req.query.days) || null;
    const data = await buildWochenplanungData(days);
    data.statusWarnungen = collectStatusWarnings();
    res.json(data);
  } catch (e) {
    console.error(e);
    res.status(500).json({ error: e.message });
  }
});

// ─── Wochenplanung Export (Excel, ein Tab je Department) ─────────────────────
app.get('/api/export/wochenplanung', async (req, res) => {
  try {
    const days     = parseInt(req.query.days) || null;
    const data     = await buildWochenplanungData(days);
    const dateStr  = new Date().toISOString().slice(0, 10);
    const dringend = urgent => urgent ? '⚠ DRINGEND' : '';

    const wb = xlsx.utils.book_new();
    const addSheet = (name, headers, rows, colWidths) => {
      const ws = xlsx.utils.aoa_to_sheet([headers, ...rows]);
      if (colWidths) ws['!cols'] = colWidths.map(wch => ({ wch }));
      xlsx.utils.book_append_sheet(wb, ws, name);
    };

    // ── Tab 1: Einkaufen (Rohware) ──
    const einkaufRows = data.families
      .filter(f => f.einkauf.stillBuySacks > 0)
      .map(f => [
        f.rohwareNr, f.rohwareName, f.familyKey,
        f.einkauf.stillBuySacks, f.einkauf.stillToBuyKg,
        f.einkauf.rohwareReichweiteTage ?? '', f.einkauf.effektiveRohwareTargetDays,
        f.einkauf.fertigwareDemontage.length > 0
          ? f.einkauf.fertigwareDemontage.map(d => `${d.sku}: ${d.stk} Stk.`).join(', ')
          : '',
        dringend(f.einkauf.rohwareUrgent),
      ]);
    addSheet('Einkaufen', [
      'Rohware-Nr.', 'Rohware', 'Familie', 'Noch kaufen (Säcke)', 'Noch kaufen (KG)',
      'Reichweite (Tage)', 'Ziel-Reichweite (Tage, inkl. Lieferzeit)', 'Fertigwarendemontage statt Neukauf', 'Dringlichkeit',
    ], einkaufRows, [14, 40, 16, 18, 18, 16, 28, 36, 14]);

    // ── Tab 2: Versand & Produktion FBA ── (ein Schritt: FNSKU sitzt schon seit
    // der Produktion auf dem Label, kein Zwischenlager/Umlagerung mehr nötig)
    const versandFbaRows = data.families.flatMap(f => f.fbaAll
      .filter(x => x.sendNow > 0 || x.newProd > 0)
      .map(x => {
        const p5 = f.fbmProduction.find(p => p.sku === x.skuBase);
        return [x.skuBase, f.rohwareName, x.mainAvail, x.fbmMinQty, x.sendNow, x.newProd,
          p5 ? p5.lotSize : '', p5 ? p5.abfuellklasse : '', dringend(x.urgent)];
      }));
    addSheet('Versand & Produktion FBA', [
      'SKU', 'Produkt', 'MAIN Bestand (Stk.)', 'FBM-Mindestbestand (bleibt)', 'Jetzt senden (Stk.)',
      'Neu produzieren (Stk.)', 'Los-Größe', 'Abfüllklasse', 'Dringlichkeit',
    ], versandFbaRows, [16, 36, 18, 22, 18, 20, 12, 14, 14]);

    // ── Tab 5: Produzieren für FBM (MAIN Lager) — ALLE Größen informativ.
    // Wichtig: Mittel-/Langsamdreher ohne Kundenauftrag sind hier rein
    // theoretischer Forecast-Bedarf (Spalte "Backlog?" = Nein) — der treibt
    // diese Woche KEINEN Einkauf/keine Demontage, nur der Produktionsbacklog-
    // Tab ist tatsächlich handlungsrelevant.
    const produzierenFbmRows = data.families.flatMap(f => f.fbmProduction
      .filter(p => p.prodNeed > 0)
      .map(p => [p.sku, p.name, p.abfuellklasse, p.prodNeed, p.tier,
        (p.tier === 'schnelldreher' || p.hatKundenauftrag) ? 'Ja' : 'Nein',
        p.lotSize, p.reichweiteWochen ?? '',
        dringend(p.reichweiteWochen !== null && p.reichweiteWochen < data.period.targetWeeks * 0.5)]));
    addSheet('Theoretischer Bedarf FBM', [
      'SKU', 'Produkt', 'Abfüllklasse', 'Theoretischer Bedarf (Stk.) — KEIN Arbeitsauftrag', 'Tempo-Klasse', 'Im Produktionsbacklog?',
      'Los-Größe', 'Reichweite (Wochen)', 'Dringlichkeit',
    ], produzierenFbmRows, [16, 36, 12, 18, 14, 10, 12, 16, 14]);

    // ── Tab: Demontage (Stufe 2 + 3 der Einkaufs-Entscheidungsreihenfolge) ──
    const demontageRows = [
      ...data.families.filter(f => f.einkauf.demontageSaecke > 0).map(f =>
        ['-9-Sack', f.sack9Sku, f.familyKey, f.einkauf.demontageSaecke, 'Säcke']),
      ...data.families.flatMap(f => f.einkauf.fertigwareDemontage.map(d =>
        ['Fertigware', d.sku, f.familyKey, d.stk, 'Stk.'])),
    ];
    addSheet('Demontage', [
      'Art', 'SKU', 'Familie', 'Menge', 'Einheit',
    ], demontageRows, [14, 20, 16, 12, 10]);

    // ── Tab: Fertigware-Überbestand (informativ, NICHT gleich "wird demontiert") ──
    // Alles, was die Reichweiten-/MHD-/FBA-Regeln erfüllt und PRINZIPIELL zur
    // Demontage geeignet wäre — die tatsächliche Menge (nur so viel wie diese
    // Woche gebraucht wird) steht im Tab "Demontage" oben.
    const ueberbestandRows = data.families.flatMap(f =>
      (f.einkauf.fertigwareUeberbestand || []).map(d => [d.sku, f.familyKey, d.stk, d.kg]));
    addSheet('FW-Überbestand (potenziell)', [
      'SKU', 'Familie', 'Potenziell demontierbar (Stk.)', 'KG',
    ], ueberbestandRows, [20, 16, 30, 12]);

    // ── Tab: Produktionsbacklog (priorisiert, kein Dienstag/Donnerstag-Modell) ──
    const prioLabel = p => ({ 1: '1 – Kundenauftrag', 2: '2 – Schnelldreher kritisch', 3: '3 – FBA dringend', 4: '4 – Zielreichweite' })[p] || p;
    const backlogRows = data.produktionsbacklog.map(b => [
      prioLabel(b.prioritaet), b.familyKey, b.rohwareName, b.sku,
      b.neuAnzulegenStk, b.bereitsOffenStk, b.offeneMoNummern.join(', '),
      b.fuellstunden ?? '', b.zweck,
      b.geplanterBedarfStk ?? '', b.produzierbareStk ?? '', b.nichtProduzierbareStk ?? '',
      b.fehlendeRohwareKg ?? '', b.erwarteterZulaufKg ?? '', b.wartend ? 'Ja' : 'Nein',
    ]);
    addSheet('Produktionsbacklog', [
      'Priorität', 'Familie', 'Rohware', 'SKU',
      'Neu anzulegen (Stk.)', 'Bereits offen (Stk., NICHT neu anlegen)', 'Offene MO-Nummern',
      'Füllstunden (Orientierung)', 'Zweck',
      'Geplanter Produktionsbedarf (Stk.)', 'Aktuell produzierbare Menge (Stk.)', 'Noch nicht produzierbare Menge (Stk.)',
      'Fehlende Rohwarenmenge (kg)', 'Erwarteter Wareneingang (kg)', 'Wartend',
    ], backlogRows, [24, 16, 30, 16, 18, 28, 24, 24, 20, 22, 22, 24, 20, 22, 10]);

    // ── Info-Tab ──
    addSheet('Info', ['Wochenplanung-Export', `Stand: ${dateStr}`], [
      [],
      ['Zeitraum', `${data.period.days} Tage Forecast-Basis`],
      ['Artikel-Daten', data.updatedAt.articles || '—'],
      ['MAIN-Lager', data.updatedAt.main || '—'],
      ['FBA-Daten (Sellerboard)', data.updatedAt.fba || '—'],
      [],
      ['Hinweis', 'Jeder Tab ist eine eigenständige To-do-Liste für das jeweilige Department.'],
    ], [24, 40]);

    const buf = xlsx.write(wb, { type: 'buffer', bookType: 'xlsx' });
    res.setHeader('Content-Disposition', `attachment; filename="Wochenplanung_${dateStr}.xlsx"`);
    res.setHeader('Content-Type', 'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet');
    res.send(buf);
  } catch (e) {
    console.error(e);
    res.status(500).json({ error: e.message });
  }
});

// ─── Cowork-Plan Export (JSON, Vorschlag für den Sonntagslauf) ──────────────
// Kein Freigabe-Status, keine Plan-ID-Verwaltung — die Doppellauf-Sicherheit
// kommt aus dem Abgleich gegen offene Fertigungsaufträge (buildWochenplanungData,
// Abschnitt A). Dies ist ein VORSCHLAG: der Sonntagslauf zeigt den Inhalt David
// zur Bestätigung, bevor etwas in MRPeasy angelegt wird (gleiche Freigabe-Regel
// wie in allen bestehenden Tagesgeschäft-Skills).
app.get('/api/export/cowork-plan', async (req, res) => {
  try {
    const days = parseInt(req.query.days) || null;
    const data = await buildWochenplanungData(days);
    const weekOf = new Date().toISOString().slice(0, 10);
    // Eindeutige Plan-ID (pro Woche) + deterministische Maßnahmen-IDs (pro
    // SKU/Rohware) — ein erneuter Cowork-Lauf in derselben Woche erzeugt
    // dieselben IDs, damit er in seinem eigenen Log/Claude-Log erkennen kann,
    // was schon gebucht wurde (Absicherung gegen Doppelbuchung ist Sache des
    // Cowork-Laufs selbst, hier nur die stabile ID dafür).
    const planId = `WP-${weekOf}`;

    const produktionsbacklog = data.produktionsbacklog.map(b => ({
      ...b, id: `${planId}-PROD-${b.sku}`,
    }));

    // FBA-Sendeplan (Versand aus vorhandenem MAIN-Bestand) — fehlte bisher
    // komplett im Cowork-Export. Eigene Liste, weil es keine Produktion ist,
    // sondern Versand. Zwei Mengen klar getrennt: sofortStk (heute aus MAIN-
    // Bestand versandfertig) und nachProduktionStk (erst versandfertig, wenn
    // die zugehörige Backlog-Position — Zweck "FBA-Nachschub" — produziert
    // wurde; dieselbe Menge wie dort, hier als spätere Versandmenge markiert).
    const fbaSendeplan = data.families.flatMap(f => f.fbaAll
      .filter(x => x.sendNow > 0 || x.newProd > 0)
      .map(x => ({
        id: `${planId}-FBA-SEND-${x.skuBase}`,
        sku: x.skuBase, familie: f.familyKey,
        sofortStk: x.sendNow, nachProduktionStk: x.newProd, dringend: x.urgent,
      })));

    const demontage = data.families
      .filter(f => f.einkauf.demontageSaecke > 0)
      .map(f => ({ id: `${planId}-MO9-${f.sack9Sku}`, sackSku: f.sack9Sku, familie: f.familyKey, saecke: f.einkauf.demontageSaecke }));

    // Fertigwarendemontage (Stufe 3 der Einkaufs-Entscheidungsreihenfolge) —
    // eigene Liste, da es eine andere Maßnahme ist als die Säcke oben
    // (bricht eine Packungsgröße in Rohware zurück statt neuer -9-Säcke).
    const fertigwareDemontage = data.families.flatMap(f =>
      f.einkauf.fertigwareDemontage.map(d => ({ id: `${planId}-FWDEM-${d.sku}`, sku: d.sku, familie: f.familyKey, stk: d.stk, kg: d.kg })));

    // Nettobedarf (kg, exakt) vs. tatsächliche Bestellmenge (kg, nach Gebinde-
    // rundung) klar getrennt — die Bestellung selbst läuft immer in ganzen
    // Säcken, der Nettobedarf ist nur die Rechengrundlage dafür.
    const einkauf = data.families
      .filter(f => f.einkauf.stillBuySacks > 0)
      .map(f => ({
        id: `${planId}-BUY-${f.rohwareNr}`,
        rohwareNr: f.rohwareNr, familie: f.familyKey,
        nettobedarfKg: f.einkauf.stillToBuyKg,
        saecke: f.einkauf.stillBuySacks,
        bestellmengeKg: +(f.einkauf.stillBuySacks * f.sackKg).toFixed(1),
        dringend: f.einkauf.rohwareUrgent,
      }));

    // Absatzdaten je SKU — damit die täglichen Einkaufs-/Demontage-Skills
    // unter der Woche gegen den dann aktuellen MRPeasy-Bestand selbst prüfen
    // können, statt dieselben Regeln ein zweites Mal zu pflegen (geschützte
    // Reichweite = FW_DEMONTAGE_SCHUTZ_WOCHEN, siehe Fertigwarendemontage oben
    // — unterhalb dieser Reichweite ab aktuellem Bestand nicht mehr anbrechen).
    // physischerBestandStk = MRPeasy "Verfügbar" (mainAvailOf) — AUSDRÜCKLICH
    // nicht um erwartete Mengen aus offenen MOs erhöht; für Ad-hoc-Umpack-
    // entscheidungen unter der Woche ist nur der tatsächlich vorhandene freie
    // Bestand relevant, nicht was theoretisch noch fertig werden könnte.
    const absatzdaten = data.families.flatMap(f => f.fbmProduction.map(p => ({
      sku: p.sku, familie: f.familyKey, rohwareNr: f.rohwareNr,
      velocityPW: p.velocityPW, physischerBestandStk: p.current,
      reichweiteWochen: p.reichweiteWochen,
      geschuetzteReichweiteWochen: FW_DEMONTAGE_SCHUTZ_WOCHEN,
      geschuetzterBestandStk: +(p.velocityPW * FW_DEMONTAGE_SCHUTZ_WOCHEN).toFixed(1),
    })));

    const lieferfaehigkeitSortiment = data.lieferfaehigkeitSortiment.map(l => ({
      id: `${planId}-LF-${l.familyKey}`, ...l,
    }));
    const eimerNachfuellliste = data.eimerNachfuellliste.map(e => ({
      id: `${planId}-EIMER-${e.familyKey}`, ...e,
    }));

    // Statuswarnung (David-Vorgabe 16.12.2026) ZUERST im Hinweistext, damit
    // sie bei einer fehlenden/unbekannten Chargenstatus-Spalte nicht in den
    // sonstigen Hinweisen zum Cowork-Lauf untergeht — genau hier wird die
    // Wochenproduktionsfreigabe (Ⓦ) tatsächlich ausgeführt.
    const statusWarnungen = collectStatusWarnings();
    const hinweisTeile = [
      'Vorschlag zur Freigabe — vor dem Anlegen in MRPeasy David zeigen. In produktionsbacklog: offeneMoNummern NIE erneut anlegen, nur neuAnzulegenStk ist tatsächlich neu.',
    ];
    if (statusWarnungen.hinweis) hinweisTeile.unshift('⚠ ' + statusWarnungen.hinweis);

    res.json({
      planId,
      weekOf,
      hinweis: hinweisTeile.join(' '),
      statusWarnungen,
      produktionsbacklog,
      fbaSendeplan,
      absatzdaten,
      demontage,
      fertigwareDemontage,
      teileUmbuchenNoetig: produktionsbacklog.length > 0 || demontage.length > 0 || fertigwareDemontage.length > 0,
      einkauf,
      lieferfaehigkeitSortiment,
      eimerNachfuellliste,
    });
  } catch (e) {
    console.error(e);
    res.status(500).json({ error: e.message });
  }
});

// ─── Server starten ───────────────────────────────────────────────────────────

const PORT = process.env.PORT || 3000;
app.listen(PORT, () => {
  console.log(`\n✓ Forecast Tool läuft auf http://localhost:${PORT}`);
  console.log('  Öffne den Link im Browser um zu starten.\n');
});
