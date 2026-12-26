import {startScanner, scanPhoto} from "./scanner.js";
import {el, locationText} from "./view.js";

const $ = id => document.getElementById(id);
const parse = window.RetailCode.parse;
let stop, paused = false, generation = 0, request, active, saving = false;
const storage = new Promise((resolve, reject) => {
  const db = indexedDB.open("familiprix-scans-" + document.body.dataset.store, 1);
  db.onupgradeneeded = () => db.result.createObjectStore("packages", {keyPath:"key"});
  db.onsuccess = () => resolve(db.result);
  db.onerror = () => reject(db.error);
}).catch(() => null);

async function local(mode, action) {
  const db = await storage;
  if (!db) throw new Error("storage");
  return new Promise((resolve, reject) => {
    const tx = db.transaction("packages", mode);
    const op = action(tx.objectStore("packages"));
    tx.oncomplete = () => resolve(op.result);
    tx.onabort = () => reject(tx.error);
  });
}

async function historyList() {
  const entries = await local("readonly", store => store.getAllKeys()).catch(() => []);
  $("history").hidden = !entries.length;
  $("recent").replaceChildren();
  for (const key of entries) {
    const button = el("button", "secondary", key);
    button.type = "button";
    button.onclick = async () => {
      const current = generation;
      const stored = await local("readonly", store => store.get(key)).catch(() => null);
      if (generation === current) lookup(stored?.barcode || key, true);
    };
    $("recent").append(button);
  }
}

function message(id, value, warning = false) {
  $(id).textContent = value;
  $(id).hidden = !value;
  $(id).classList.toggle("warning", warning);
}

function closeCamera() {
  stop?.();
  stop = null;
  paused = false;
  $("pause").hidden = true;
  $("viewer").hidden = true;
  $("zoom").hidden = true;
  $("open").hidden = false;
  $("flash").hidden = true;
  message("camera-status", "");
}

function pauseCamera() {
  if (!stop) return;
  stop.pause();
  paused = true;
  $("pause").textContent = "Reprendre";
  message("camera-status", "Lecture en pause");
}

function reset() {
  ++generation;
  request?.abort();
  active = null;
  $("capture").hidden = false;
  $("again").hidden = $("record").hidden = true;
  $("formats").hidden = true;
  $("details").reset();
  $("locations").replaceChildren();
  $("options").replaceChildren();
  message("feedback", "");
  message("saved", "");
}

function openCamera() {
  if (saving) return;
  if (active?.dirty && !$("details").hidden && !confirm("Abandonner les modifications de cette fiche ?")) return;
  reset();
  $("barcode").value = "";
  $("pause").textContent = "Pause";
  paused = false;
  window.scrollTo(0,0);
  if (stop) {
    stop.resume();
    message("camera-status", "Cadrez un seul code-barres.");
    return;
  }
  $("viewer").hidden = false;
  $("open").hidden = true;
  $("flash").setAttribute("aria-pressed", "false");
  message("camera-status", "Ouverture de la caméra…");
  const session = startScanner($("video"), code => {
    if (!paused) lookup(code, true);
  }, (text, ended) => {
    if (ended) closeCamera();
    message("camera-status", text);
  }, controls => {
    $("pause").hidden = false;
    const buttons = [...$("zoom").querySelectorAll("button")];
    const select = zoom => {
      for (const button of buttons) button.setAttribute("aria-pressed", String(Number(button.dataset.zoom) === zoom));
      controls.zoom(zoom);
    };
    let preferred = 2;
    try {
      const saved = Number(localStorage.getItem("familiprixZoom"));
      if (buttons.some(b => Number(b.dataset.zoom) === saved)) preferred = saved;
    } catch { /* Private browsing may disable storage. */ }
    select(preferred);
    $("zoom").hidden = false;
    for (const button of buttons) button.onclick = () => {
      select(Number(button.dataset.zoom));
      try { localStorage.setItem("familiprixZoom", button.dataset.zoom); } catch {}
    };
    $("flash").hidden = !controls.hasTorch;
    $("flash").onclick = () => {
      const enabled = $("flash").getAttribute("aria-pressed") !== "true";
      $("flash").setAttribute("aria-pressed", String(enabled));
      controls.torch(enabled);
    };
  });
  if (!$("viewer").hidden) stop = session;
}

async function api(url, options = {}) {
  const controller = new AbortController();
  const signal = request.signal;
  const abort = () => controller.abort();
  signal.addEventListener("abort", abort, {once:true});
  const timer = setTimeout(abort, 8000);
  try {
    const res = await fetch(url, {...options, signal:controller.signal, cache:"no-store"});
    if (res.status === 404) return null;
    const data = await res.json();
    if (!res.ok) throw new Error(data.error || "Service indisponible");
    return data;
  } finally {
    clearTimeout(timer);
    signal.removeEventListener("abort", abort);
  }
}

function picture(src) {
  active.photo = src || "";
  const img = $("image");
  img.hidden = $("remove").hidden = !src;
  img.onerror = () => {
    if (active?.photo === src) picture("");
  };
  if (src) img.src = src;
  else img.removeAttribute("src");
}

function scope() {
  const demo = document.body.dataset.store === "public-demo";
  const shared = active.auth?.authenticated && active.auth.role !== "viewer"
    && Boolean(active.auth.public_demo) === demo && active.store === "absent";
  active.shared = shared;
  $("save").textContent = shared ? (demo ? "Ajouter à la démo publique" : "Ajouter au catalogue") : "Enregistrer sur cet appareil";
  $("scope").textContent = shared ? "Sans emplacement pour le moment." :
    "Fiche locale uniquement. Le catalogue partagé ne sera pas modifié.";
}

function fill(product, badge) {
  $("record").hidden = false;
  $("details").hidden = Boolean(active.doc);
  $("badge").textContent = badge;
  $("name").value = product.name || "";
  $("title").textContent = product.name || "Nouveau produit";
  $("maker").value = $("brand").textContent = product.brand || "";
  $("sku").value = product.product_code || "";
  $("store-code").textContent = active.doc?.store_codes.length ?
    "Familiprix : " + active.doc.store_codes.join(", ") : "";
  $("notes").value = product.description || "";
  active.suggestedNotes = Boolean(product.source && product.description);
  $("description").textContent = active.doc ? product.description || "" : "";
  $("source").hidden = !product.source;
  $("source").textContent = product.source || "";
  $("source").removeAttribute("href");
  if (product.source_url?.startsWith("https://")) $("source").href = product.source_url;
  $("confirm").checked = false;
  picture(product.image_url);
  scope();
}

function showStore(doc) {
  active.doc = doc;
  const description = doc.description || {};
  fill({name:doc.title, brand:doc.facts.brand?.value, image_url:doc.image_url,
    description:description.value, source:description.source, source_url:description.url},
    doc.locations.length ? "Au plan du magasin" : "Catalogue · Sans emplacement");
  $("locations").replaceChildren(...doc.locations.map(p => el("p", "", locationText(p) +
    (p.in_stock === 0 ? " · Rupture signalée" : ""))));
}

async function findSources(item, sku = "") {
  const run = ++item.run;
  const doc = item.doc;
  const note = item.store === "offline" ? "Magasin hors ligne. " : "";
  message("feedback", note + "Recherche de la fiche exacte…");
  try {
    const params = new URLSearchParams({barcode:item.code, sku});
    const result = await api("/api/scan/sources?" + params);
    if (item !== active || run !== item.run || saving || item.dirty) return;
    const matches = result.matches.filter(m => m.barcode === item.code);
    if (doc) {
      // A separate official record can supplement a sparse card. Never
      // substitute a community description or a variant for a store product.
      const official = matches.find(m => m.official && sku && m.product_code &&
        m.product_code.replace(/^0+/, "") === sku.replace(/^0+/, ""));
      if (official) {
        const button = el("a", "", "Fiche Familiprix · " + official.name);
        button.href = official.source_url;
        button.target = "_blank";
        button.rel = "noopener noreferrer";
        $("options").append(button);
        if (!doc.image_url && official.image_url) picture(official.image_url);
        if (!doc.description && official.description) $("description").textContent = official.description;
      }
      message("feedback", "");
      return;
    }
    $("options").replaceChildren();
    if (!matches.length) {
      message("feedback", note + "Aucune fiche exacte. Saisissez les détails de l’emballage.", true);
      return;
    }
    if (matches.length === 1) {
      fill(matches[0], matches[0].official ? "Familiprix · UPC identique" : "Suggestion à vérifier");
      message("feedback", note + "Vérifiez le format et la variante avant de confirmer.");
      return;
    }
    message("feedback", note + "Plusieurs fiches proposées pour ce code. Choisissez l’emballage correspondant.", true);
    for (const m of matches) {
      const btn = el("button", "secondary", m.name + " · " + m.source);
      btn.onclick = () => {
        if (item !== active || item.dirty) return;
        fill(m, "Suggestion à vérifier");
      };
      $("options").append(btn);
    }
  } catch {
    if (active === item && run === item.run && !item.dirty)
      message("feedback", note + "Sources externes indisponibles.", true);
  }
}

async function lookup(value, decoded = false) {
  if (saving) return;
  pauseCamera();
  reset();
  const digits = value.replace(/[\s-]/g,"");
  const expanded = !decoded && digits.length === 8 && parse(digits, "upc_e");
  const standard = parse(digits);
  if (expanded && standard) {
    message("feedback", "Deux formats possibles. Scannez les barres ou choisissez le format imprimé.", true);
    $("formats").hidden = false;
    $("formats").replaceChildren(...[["EAN-8", standard], ["UPC-E", expanded]].map(([label, code]) => {
      const button = el("button", "secondary", label + " · " + code);
      button.onclick = () => lookup(code, true);
      return button;
    }));
    return;
  }
  const code = standard || expanded;
  if (!code) {
    message("feedback","Code incomplet ou invalide. Vérifiez les chiffres imprimés.",true);
    return;
  }
  const key = code.padStart(14, "0");
  const item = active = {key, code, run:0, photo:"", store:"loading"};
  request = new AbortController();
  $("barcode").value = code;
  $("barcode").blur();
  $("again").hidden = false;
  $("capture").hidden = !stop;
  if (stop) {
    $("pause").textContent = "Scanner le suivant";
    message("camera-status", "Code lu · " + code);
  }
  $("history").open = false;
  message("feedback", decoded ? "Code lu. Recherche dans le catalogue…" : "Lecture du catalogue…");
  const saved = local("readonly", store => store.get(key)).catch(() => null);
  let doc;
  try {
    doc = await api("/api/catalogue/item?key=gtin:" + key);
    if (doc && (doc.key !== "gtin:" + key || !doc.barcodes.some(c => parse(c)?.padStart(14,"0") === key)))
      throw new Error("mismatch");
    item.store = doc ? "found" : "absent";
  } catch {
    item.store = "offline";
    doc = null;
  }
  if (item !== active) return;
  if (doc) {
    showStore(doc);
    message("feedback", "");
    if (doc.conflicts.length || doc.store_codes.length > 1) {
      message("feedback", "Données divergentes. Vérifiez l’emballage.", true);
    } else if ((!doc.image_url || !doc.description) && doc.store_codes.length === 1) {
      void findSources(item,doc.store_codes[0]);
    }
    return;
  }
  const auth = item.store === "absent" ? api("/api/auth/status").catch(() => null) : null;
  const localDoc = await saved;
  if (active !== item) return;
  fill(localDoc || {}, localDoc ? "Fiche sur cet appareil" : "Nouveau produit");
  if (localDoc) message("feedback", item.store === "offline" ? "Magasin hors ligne." : "");
  else void findSources(item);
  item.auth = await auth;
  if (active === item && !saving) scope();
}

function dirty() {
  active.dirty = true;
  active.run++;
  $("options").replaceChildren();
  $("confirm").checked = false;
  message("saved", "");
  message("feedback", active.store === "offline" ? "Magasin hors ligne." : "");
}

async function attachPhoto(file) {
  const item = active;
  dirty();
  const edit = item.run;
  const url = URL.createObjectURL(file);
  try {
    const image = new Image();
    image.src = url;
    await image.decode();
    if (active !== item || item.run !== edit || saving) return;
    const scale = Math.min(1, 960 / Math.max(image.naturalWidth, image.naturalHeight));
    const canvas = document.createElement("canvas");
    canvas.width = Math.round(image.naturalWidth * scale);
    canvas.height = Math.round(image.naturalHeight * scale);
    canvas.getContext("2d").drawImage(image, 0, 0, canvas.width, canvas.height);
    picture(canvas.toDataURL("image/jpeg", 0.84));
    scope();
  } catch {
    if (active === item) message("saved", "Photo illisible. Réessayez.", true);
  } finally { URL.revokeObjectURL(url); }
}

$("details").onsubmit = async e => {
  e.preventDefault();
  const item = active;
  if (saving || !item || item.doc || !parse($("barcode").value) ||
      parse($("barcode").value) !== item.code || !$("confirm").checked) return;
  const product = {key:item.key, barcode:item.code, name:$("name").value.trim(), brand:$("maker").value.trim(),
    product_code:$("sku").value.trim(), description:$("notes").value.trim(), image_url:item.photo, confirmed:true};
  if (product.name.length < 2) return message("saved", "Vérifiez le nom du produit.", true);
  saving = true;
  item.run++;
  const controls = document.querySelectorAll("input, button, textarea");
  controls.forEach(c => c.disabled = true);
  message("feedback", "");
  try {
    if (item.shared) {
      if (product.image_url.startsWith("data:")) {
        product.photo = product.image_url;
        product.image_url = "";
      }
      const result = await api("/api/scan/add", {method:"POST", headers:{"Content-Type":"application/json",
        "X-CSRF-Token":item.auth.csrf_token},body:JSON.stringify(product)});
      if (!result?.success || result.barcode !== item.code) throw new Error("Ajout non confirmé.");
      message("saved", item.auth.public_demo ? "Ajouté à la démo publique." : "Ajouté au catalogue du magasin.");
    } else {
      await local("readwrite", store => store.put(product));
      message("saved", "Enregistré sur cet appareil uniquement.");
      void historyList();
    }
    $("title").textContent = product.name;
    $("brand").textContent = product.brand;
    $("description").textContent = product.description;
    $("badge").textContent = item.shared ? "Catalogue · Sans emplacement" : "Fiche sur cet appareil";
    $("details").hidden = true;
    $("options").replaceChildren();
    $("saved").scrollIntoView({block:"nearest"});
  } catch (error) {
    message("saved", item.shared ? "Ajout non confirmé. " + error.message :
      "Enregistrement impossible sur cet appareil. Vérifiez l’espace de stockage.", true);
  } finally {
    controls.forEach(c => c.disabled = false);
    saving = false;
  }
};

for (const id of ["open", "again", "next"]) $(id).onclick = openCamera;
$("stop").onclick = closeCamera;
$("pause").onclick = () => paused ? openCamera() : pauseCamera();
$("lookup").onsubmit = e => {e.preventDefault(); lookup($("barcode").value);};
$("barcode").oninput = () => { pauseCamera(); if (active) reset(); };
$("details").oninput = event => {
  if (event.target.id === "confirm" || event.target.type === "file") return;
  dirty();
  if (active.suggestedNotes && event.target.id !== "notes") $("notes").value = "";
  active.suggestedNotes = false;
  if (event.target.id !== "notes") {
    if (!active.photo.startsWith("data:")) picture("");
    $("source").hidden = true;
    $("title").textContent = $("name").value || "Nouveau produit";
    $("brand").textContent = $("maker").value;
    $("badge").textContent = "Saisie manuelle";
  }
  scope();
};
$("retry").onclick = () => {
  if (!$("sku").reportValidity()) return;
  if ($("name").value && !window.confirm("Remplacer la saisie si une fiche est trouvée ?")) return;
  active.dirty = false;
  findSources(active, $("sku").value);
};
$("take").onclick = () => $("package").click();
$("package").onchange = e => {
  const file = e.target.files[0];
  if (file && active) attachPhoto(file);
  e.target.value = "";
};
$("remove").onclick = () => { dirty(); picture(""); scope(); };
$("import").onclick = () => { closeCamera(); $("photo").click(); };
$("photo").onchange = async e => {
  const file = e.target.files[0];
  e.target.value = "";
  if (!file) return;
  reset();
  const current = generation;
  message("camera-status", "Lecture de la photo…");
  try {
    const code = await scanPhoto(file);
    if (current !== generation) return;
    if (code) lookup(code, true);
    else message("camera-status", "Code illisible. Vérifiez les chiffres imprimés.");
  } catch {
    if (current === generation) message("camera-status", "Vérifiez la photo et cadrez un seul code.");
  }
};
window.addEventListener("pagehide", () => { closeCamera(); request?.abort(); });
void historyList();
if (new URLSearchParams(location.search).get("camera") === "1") openCamera();
