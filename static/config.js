// ── App globals ──────────────────────────────────────────────────────────────
let allProductsCache = [];
let mapLayouts = [];
let searchTimer = null;
let clientSearchTimer = null;
let currentClientMatches = [];
let lastProductsRefreshAt = 0;
let lastLayoutsRefreshAt = 0;
let dirtyLayoutAisles = new Set();
let openPlanNodes = new Set();
let planStartDraft = null;
let currentScanProduct = null;
let pendingLookupProduct = null;
let pendingLookupAssist = null;
let lastLookedUpBarcode = '';
let activeLookupBarcode = '';

const STORAGE_KEYS = {
  cursor: 'familiprixCursor',
  activeTab: 'familiprixActiveTab',
  scanDraft: 'familiprixScanDraft',
  addDraft: 'familiprixAddDraft',
  clientDraft: 'familiprixClientDraft',
  expiryInitials: 'familiprixExpiryInitials',
  editorSession: 'familiprixEditorSession',
  planSnapshot: 'familiprixPlanSnapshot',
  store: 'familiprixStore'
};

const publicDemo = document.body?.dataset?.publicDemo === 'true';
if (publicDemo) {
  for (const key of Object.keys(STORAGE_KEYS)) STORAGE_KEYS[key] += ':demo';
}

// Store identity is supplied by the server, never selected by browser input.
const STORES = (() => {
  const element = document.getElementById('store-config');
  if (!element) return [];
  try { return [JSON.parse(element.textContent)]; } catch (_) { return []; }
})();

// Customer service stays immediately available. Store-maintenance views require
// the same server-verified employee session.
const LOCKED_TABS = new Set(['expiry', 'scan', 'add']);

let backendInfo = {
  backend: 'sqlite',
  shared_sync: false,
  label: 'SQLite locale',
  needs_shared_database: true,
  ai_enabled: false,
  ai_provider: '',
  ai_provider_label: '',
  duplicate_slots: 0,
  duplicate_barcodes: 0
};

const cursor = {
  aisle: 1,
  facing: 'Avant',
  side: 'Gauche',
  section: 1,
  shelf: 1,
  position: 1,
  maxSection: 1,
  maxPosition: 8,
  maxShelf: 5
};

const SEARCH_STOPWORDS = new Set([
  'a','ai','an','and','au','aux','avec','ce','ces','cette','chacun','chacune','client','comme',
  'dans','de','des','du','en','entre','et','for','how','i','il','ils','jai','je',
  'la','le','les','mais','me','moi','mon','my','nous','of','on','or','ou','par','pas',
  'pour','que','qui','sans','si','son','sur','the','to','un','une',
  'with','without','y',
  // Filler words of a spoken client request — mirror of routes/products.py.
  'besoin','cherche','cherchez','chose','choses','conseil','conseillez',
  'contre','donner','faudrait','faut','madame','medicament','medicaments',
  'est','mal','male','maux','meilleur','meilleure','monsieur','peut','peux','plait',
  'pourquoi','prendre',
  'produit','produits','quel','quelle','quels','quelles','quelque','quelques',
  'quoi','recommande',
  'recommandez','suggestion','svp','veut','veux','voudrais',
  // Request-shaping words affect presentation, not product retrieval.
  'all','available','avoir','avons','context','contexts','contexte','contextes',
  'difference','differences','different','differents','differentes','dire','dis','dit',
  'explain','explique','expliquer','flavor','flavors','flavour','flavours','gout','gouts',
  'have','laquelle','lesquelles','lequel','lesquels','magasin','montrer','montre','qu',
  'saveur','saveurs','show','sorte','sortes','store','te','tell','tout','tous','toute',
  'should','sont','toutes','tu','type','types','usage','usages','use','uses',
  'utiliser','vous','why','you'
]);

window.AppConfig = { STORAGE_KEYS, LOCKED_TABS, SEARCH_STOPWORDS, STORES, publicDemo };
