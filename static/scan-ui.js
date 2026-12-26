// ── Rayon context ─────────────────────────────────────────────────────────────
let rayonCtx = {aisle:'', side:'Gauche', section:'1', shelf:''};

// Fill the allée autocomplete with every existing allée (numbers + names), so
// the user can pick the right one instead of retyping it (and avoid typos like
// "tet" never matching "test"). Names sort after numbers.
function populateRayonAisleList() {
  const dl = document.getElementById('rayonAisleList');
  if (!dl) return;
  const aisles = mapLayouts.map(l => String(l.aisle))
    .sort((a, b) => (Number(a) || 1e9) - (Number(b) || 1e9) || a.localeCompare(b));
  dl.innerHTML = aisles.map(a => `<option value="${esc(a)}"></option>`).join('');
}

// List the tablettes of the chosen côté/façade/présentoir + section in the
// "Tablette" autocomplete, WITH their labels (📎 Accroche, custom names, 📦 Libre)
// so accroches/crochets are visible and pickable.
function updateRayonShelfOptions() {
  const dl = document.getElementById('rayonShelfList');
  if (!dl) return;
  const aisle = (document.getElementById('rayonAisle')?.value || '').trim();
  const side = document.getElementById('rayonSide')?.value || 'Gauche';
  const section = (document.getElementById('rayonSection')?.value || '1').trim() || '1';
  const config = aisle ? getAisleLayoutConfig(aisle) : null;
  let shelves = [], labels = [];
  if (side === 'Gauche' || side === 'Droite') {
    const sec = config?.sides?.[side]?.sections?.[parseInt(section) - 1];
    shelves = sec?.shelves || []; labels = sec?.labels || [];
  } else if (side === 'Façade A') { shelves = config?.facade_a?.shelves || []; labels = config?.facade_a?.labels || []; }
  else if (side === 'Façade B') { shelves = config?.facade_b?.shelves || []; labels = config?.facade_b?.labels || []; }
  else {
    for (const p of (config?.presentoirs || [])) for (const f of (p.facades || []))
      if (side === `${p.name} - ${f.name}`) { shelves = f.shelves || []; labels = f.labels || []; }
  }
  dl.innerHTML = shelves.map((posCount, i) => {
    const lbl = (labels[i] || '').trim();
    const isLibre = Number(posCount) === 0;
    const tag = lbl ? `${isLibre ? '📦' : '📎'} ${lbl}` : (isLibre ? '📦 Libre' : '');
    return `<option value="${i + 1}">T${i + 1}${tag ? ' — ' + esc(tag) : ''}</option>`;
  }).join('');
}

function updateRayonSideOptions() {
  populateRayonAisleList();
  const aisle = (document.getElementById('rayonAisle')?.value || '').trim();
  const select = document.getElementById('rayonSide');
  if (!select) return;
  const current = select.value;
  const config = aisle ? getAisleLayoutConfig(aisle) : null;
  let html = '<option value="Gauche">Côté A</option><option value="Droite">Côté B</option>';
  // Façades (end caps)
  if ((config?.facade_a?.shelves || []).length > 0) html += '<option value="Façade A">🔲 Façade A</option>';
  if ((config?.facade_b?.shelves || []).length > 0) html += '<option value="Façade B">🔲 Façade B</option>';
  // Présentoirs — each façade is selectable
  (config?.presentoirs || []).forEach(p => {
    (p.facades || []).forEach(f => {
      const sv = `${p.name} - ${f.name}`;
      html += `<option value="${esc(sv)}">📦 ${esc(p.name)} · ${esc(f.name)}</option>`;
    });
  });
  select.innerHTML = html;
  if ([...select.options].some(o => o.value === current)) select.value = current;
}

let scanTarget = '';
const reviewedScanPositions = new Map();

function placementIdentity(p) {
  return Object.fromEntries(['aisle','side','section','shelf','position','barcode'].map(k => [k,p[k]]));
}
let scanSaving = false;
let scanLookupVersion = 0;

function resetScanLookup() {
  scanLookupVersion++;
  reviewedScanPositions.clear();
  scanTarget = '';
  pendingLookupProduct = pendingLookupAssist = currentScanProduct = null;
  lastLookedUpBarcode = activeLookupBarcode = '';
  document.getElementById('scanResult').textContent = '';
}

function currentScanTarget() {
  return JSON.stringify([document.getElementById('scanInput').value.trim(), rayonCtx.aisle,
    rayonCtx.side, rayonCtx.section, rayonCtx.shelf, nextRayonPosition()]);
}

async function savePlacement(payload, move=false) {
  if (scanSaving) return null;
  if (!scanTarget || scanTarget !== currentScanTarget()
      || !barcodeExactVariants(activeLookupBarcode).has(payload.barcode)
      || String(payload.position) !== nextRayonPosition()) {
    resetScanLookup();
    document.getElementById('scanResult').innerHTML =
      '<div class="msg warning">Le code ou la position a changé. Vérifiez de nouveau le code.</div>';
    return null;
  }
  scanSaving = true;
  const version = scanLookupVersion;
  const controls = document.querySelectorAll('#scan input:enabled, #scan select:enabled, #scan button:enabled');
  controls.forEach(el => el.disabled = true);
  try {
    const data = await (move ? apiUpdateProduct(payload) : apiAddProduct(payload));
    if (version !== scanLookupVersion) {
      if (data.product) upsertCachedProduct(data.product);
      return null;
    }
    return data;
  } finally {
    controls.forEach(el => el.disabled = false);
    scanSaving = false;
  }
}

function updateRayonCtx() {
  rayonCtx.aisle   = (document.getElementById('rayonAisle')?.value   || '').trim();
  rayonCtx.side    =  document.getElementById('rayonSide')?.value    || 'Gauche';
  rayonCtx.section = (document.getElementById('rayonSection')?.value || '1').trim() || '1';
  rayonCtx.shelf   = (document.getElementById('rayonShelf')?.value   || '').trim();
  if (scanTarget && scanTarget !== currentScanTarget()) resetScanLookup();
  updateRayonShelfOptions();   // refresh the tablette/accroche list for this côté+section
  const badge = document.getElementById('rayonBadge');
  if (!badge) return;
  if (rayonCtx.aisle && rayonCtx.shelf) {
    badge.style.background = '#fff0f0';
    badge.style.color = '#c8102e';
    const shelfLabel = getShelfLabel(rayonCtx.aisle, rayonCtx.side, rayonCtx.section, rayonCtx.shelf);
    const isLibreShelf = _isLibreShelf(rayonCtx.aisle, rayonCtx.side, rayonCtx.section, rayonCtx.shelf);
    const labelSuffix = shelfLabel ? ` — <em style="color:${isLibreShelf?'#8b5cf6':'#92400e'}">${isLibreShelf?'📦':'📎'} ${esc(shelfLabel)}</em>` : (isLibreShelf ? ' — <em style="color:#8b5cf6">📦 Mode libre</em>' : '');
    const nextPos = isLibreShelf ? '' : ` <span style="background:#c8102e;color:#fff;border-radius:6px;padding:2px 8px;font-size:13px;font-weight:800;margin-left:6px">P${nextRayonPosition()}</span>`;
    badge.innerHTML = `📍 <strong>Allée ${esc(rayonCtx.aisle)}</strong> — ${esc(rayonLabel().split(' — ').slice(1).join(' — '))}${labelSuffix}${nextPos}`;
    refreshRayonList();
  } else {
    badge.style.background = '#f8fafc';
    badge.style.color = '#94a3b8';
    badge.textContent = 'Choisissez une allée et une tablette pour commencer';
    document.getElementById('rayonListCard').style.display = 'none';
  }
}

function rayonLabel() {
  if (!rayonCtx.aisle || !rayonCtx.shelf) return 'emplacement non défini';
  const sideDisplay = rayonCtx.side === 'Gauche' ? 'Côté A' : rayonCtx.side === 'Droite' ? 'Côté B' : rayonCtx.side;
  const sectionPart = (rayonCtx.side === 'Gauche' || rayonCtx.side === 'Droite') ? ` — Section ${rayonCtx.section}` : '';
  return `Allée ${rayonCtx.aisle} — ${sideDisplay}${sectionPart} — Tablette ${rayonCtx.shelf}`;
}

// Open the Scan tab pre-aimed at an exact slot — works for côté sections,
// accroches, façades and présentoirs. Position auto-starts at the next free spot.
function startScanAt(aisle, side, section, shelf, position='') {
  if (typeof requireEditorSession === 'function' && !requireEditorSession('scanner')) return;
  if (typeof switchTab === 'function') switchTab('scan');
  const pos = document.getElementById('rayonStartPos');
  if (pos) pos.value = String(position);
  const aEl = document.getElementById('rayonAisle'); if (aEl) aEl.value = String(aisle);
  updateRayonSideOptions();   // rebuild côté/façade/présentoir options for this allée
  const sEl  = document.getElementById('rayonSide');    if (sEl)  sEl.value  = String(side);
  const secEl = document.getElementById('rayonSection'); if (secEl) secEl.value = String(section || '1');
  const shEl  = document.getElementById('rayonShelf');   if (shEl)  shEl.value  = String(shelf);
  updateRayonCtx();
  if (document.getElementById('scan')?.classList.contains('active') && !hasActiveCamera()) {
    void toggleCamera();
  }
}

function nextRayonPosition() {
  const {aisle, side, section, shelf} = rayonCtx;
  if (!aisle || !shelf) return '1';
  // Manual override: if a start position is set, scan there (then it auto-advances).
  const manual = (document.getElementById('rayonStartPos')?.value || '').trim();
  if (manual && parseInt(manual) > 0) return String(parseInt(manual));
  const taken = allProductsCache
    .filter(p => String(p.aisle) === aisle && p.side === side &&
                 String(p.section || '1') === section && String(p.shelf) === shelf)
    .map(p => parseInt(p.position) || 0);
  return taken.length ? String(Math.max(...taken) + 1) : '1';
}

// Keep the manual start position flowing: after placing at N, advance it to N+1.
function bumpRayonStartPos(filledPos) {
  const el = document.getElementById('rayonStartPos');
  if (el && el.value.trim()) el.value = String((parseInt(filledPos) || 0) + 1);
}

// Number of fixed positions on the current tablette (0 = mode libre / illimité).
function rayonShelfPositionCount() {
  const {aisle, side, section, shelf} = rayonCtx;
  const config = getAisleLayoutConfig(aisle);
  const ti = parseInt(shelf) - 1;
  if (side === 'Gauche' || side === 'Droite')
    return Number(config?.sides?.[side]?.sections?.[parseInt(section) - 1]?.shelves?.[ti]) || 0;
  if (side === 'Façade A') return Number(config?.facade_a?.shelves?.[ti]) || 0;
  if (side === 'Façade B') return Number(config?.facade_b?.shelves?.[ti]) || 0;
  for (const pres of (config?.presentoirs || []))
    for (const f of (pres.facades || []))
      if (side === `${pres.name} - ${f.name}`) return Number(f.shelves?.[ti]) || 0;
  return 0;
}

// The next tablette to scan after the current one is full, following the plan:
// next tablette in the section, then next section, then (Côté A → Côté B).
// Returns {side, section, shelf} or null at the end of the plan.
function nextRayonShelf() {
  const {aisle, side, section, shelf} = rayonCtx;
  const config = getAisleLayoutConfig(aisle);
  const ti = parseInt(shelf) - 1;
  if (side === 'Gauche' || side === 'Droite') {
    const sections = config?.sides?.[side]?.sections || [];
    const si = parseInt(section) - 1;
    if (sections[si] && ti + 1 < sections[si].shelves.length)
      return {side, section: String(si + 1), shelf: String(ti + 2)};
    for (let ns = si + 1; ns < sections.length; ns++)
      if ((sections[ns].shelves || []).length) return {side, section: String(ns + 1), shelf: '1'};
    if (side === 'Gauche') {                 // roll over to Côté B
      const right = config?.sides?.Droite?.sections || [];
      for (let ns = 0; ns < right.length; ns++)
        if ((right[ns].shelves || []).length) return {side: 'Droite', section: String(ns + 1), shelf: '1'};
    }
    return null;
  }
  // Flat fixtures (façade / présentoir): just advance to the next tablette.
  let shelves = [];
  if (side === 'Façade A') shelves = config?.facade_a?.shelves || [];
  else if (side === 'Façade B') shelves = config?.facade_b?.shelves || [];
  else for (const pres of (config?.presentoirs || []))
    for (const f of (pres.facades || []))
      if (side === `${pres.name} - ${f.name}`) shelves = f.shelves || [];
  if (ti + 1 < shelves.length) return {side, section: '1', shelf: String(ti + 2)};
  return null;
}

// After a scan fills the LAST position of a fixed-count tablette, jump the rayon
// to the next tablette/section automatically so mapping flows without manual
// changes. No-op on libre shelves or at the end of the plan. Returns true if it
// moved (and then it has refreshed the badge/list).
function maybeAdvanceRayon(filledPos) {
  const count = rayonShelfPositionCount();
  if (count <= 0) return false;                          // libre = unlimited, stay
  if ((parseInt(filledPos) || 0) < count) return false;  // tablette not full yet
  const next = nextRayonShelf();
  if (!next) return false;                               // end of plan — stay put
  if (next.side !== rayonCtx.side) {
    const s = document.getElementById('rayonSide');
    if (s) s.value = next.side;
  }
  const secEl = document.getElementById('rayonSection'); if (secEl) secEl.value = next.section;
  const shEl  = document.getElementById('rayonShelf');   if (shEl)  shEl.value  = next.shelf;
  updateRayonCtx();   // syncs rayonCtx, badge and list to the new tablette
  const res = document.getElementById('scanResult');
  if (res) res.insertAdjacentHTML('beforeend',
    `<div class="msg info" style="margin-top:6px">➡ Tablette pleine — passage à <strong>${esc(rayonLabel().split(' — ').slice(1).join(' — '))}</strong></div>`);
  return true;
}

function refreshRayonList() {
  const {aisle, side, section, shelf} = rayonCtx;
  if (!aisle || !shelf) return;
  const products = allProductsCache
    .filter(p => String(p.aisle) === aisle && p.side === side &&
                 String(p.section || '1') === section && String(p.shelf) === shelf)
    .sort((a, b) => (parseInt(a.position) || 0) - (parseInt(b.position) || 0));
  const card  = document.getElementById('rayonListCard');
  const list  = document.getElementById('rayonProductList');
  const count = document.getElementById('rayonCount');
  if (!card) return;
  card.style.display = '';
  count.textContent = products.length;
  if (!products.length) {
    list.innerHTML = '<div class="empty">Aucun produit scanné sur ce rayon.</div>';
    return;
  }
  list.innerHTML = products.map(p => `
    <div style="display:flex;align-items:center;gap:8px;padding:7px 0;border-bottom:1px solid #f1f5f9">
      <div style="flex:none;width:30px;height:30px;background:#f1f5f9;border-radius:7px;display:flex;align-items:center;justify-content:center;font-size:11px;font-weight:700;color:#64748b">P${esc(p.position)}</div>
      <div style="flex:1;min-width:0">
        <div style="font-weight:600;font-size:13px;overflow:hidden;text-overflow:ellipsis;white-space:nowrap">${esc(p.name)}</div>
        ${p.brand ? `<div style="font-size:11px;color:#64748b">${esc(p.brand)}</div>` : ''}
        ${p.barcode ? `<div style="font-size:10px;color:#94a3b8;font-family:monospace">${esc(p.barcode)}</div>` : ''}
      </div>
      <button class="btn btn-outline btn-inline" style="flex:none;font-size:11px;padding:3px 8px;color:#c8102e;border-color:#c8102e" onclick="deleteProduct(${p.id})" title="Retirer">✕</button>
    </div>`).join('');
}

async function addProductToCurrentRayon(productId, position) {
  if (!requireEditorSession('ajouter un emplacement')) return;
  const existing = allProductsCache.find(p => p.id === productId);
  if (!existing) return;
  const payload = {
    name: existing.name, brand: existing.brand || '', description: existing.description || '',
    image_url: existing.image_url || '', source_url: existing.source_url || '',
    search_terms: existing.search_terms || '', usage_notes: existing.usage_notes || '',
    alternative_suggestions: existing.alternative_suggestions || '', barcode: existing.barcode || '',
    product_code: existing.product_code || '',
    ...readScanPlano(),   // PLANO/hors-plano + produit plano caché dessous, chosen on this screen
    aisle: rayonCtx.aisle, side: rayonCtx.side, section: rayonCtx.section || '1',
    shelf: rayonCtx.shelf, position
  };
  const data = await savePlacement(payload);
  if (!data) return;
  if (data.success !== false && !data.error) {
    if (data.product) upsertCachedProduct(normalizeProduct(data.product));
    // The server already returned the updated row (upserted above) — no need to
    // re-download the whole product list. This keeps rapid scanning instant and
    // cool on phones; the periodic soft refresh resyncs anything else.
    finishConfirmed(`"${existing.name}" ajouté à ${rayonLabel()} — Pos. ${position}.`, '', position);
  } else {
    document.getElementById('scanResult').innerHTML = `<div class="msg error">${esc(data.error || 'Erreur d’ajout.')}</div>`;
  }
}

async function moveProductToCurrentRayon(productId, position) {
  if (!requireEditorSession('déplacer un produit')) return;
  const existing = allProductsCache.find(p => p.id === productId);
  if (!existing) return;
  const payload = {
    ...existing,
    aisle: rayonCtx.aisle, side: rayonCtx.side, section: rayonCtx.section || '1',
    shelf: rayonCtx.shelf, position
  };
  payload.move_from = reviewedScanPositions.get(productId);
  if (!payload.move_from) return;
  const data = await savePlacement(payload, true);
  if (!data) return;
  if (data.success !== false && !data.error) {
    if (data.product) upsertCachedProduct(normalizeProduct(data.product));
    // The server already returned the updated row (upserted above) — no need to
    // re-download the whole product list. This keeps rapid scanning instant and
    // cool on phones; the periodic soft refresh resyncs anything else.
    finishConfirmed(`"${existing.name}" déplacé à ${rayonLabel()} — Pos. ${position}.`, '', position);
  } else {
    document.getElementById('scanResult').innerHTML = `<div class="msg error">${esc(data.error || 'Erreur de déplacement.')}</div>`;
  }
}

// ── Scan lookup ───────────────────────────────────────────────────────────────
function currentLookupAssistPayload() {
  return {
    name: document.getElementById('scanProductName')?.value.trim() || '',
    brand: document.getElementById('scanProductBrand')?.value.trim() || '',
    description: document.getElementById('scanProductDescription')?.value.trim() || '',
    barcode: document.getElementById('scanInput')?.value.trim() || ''
  };
}

function renderLookupAssistPreview() {
  const preview = document.getElementById('lookupAssistPreview');
  const status = document.getElementById('lookupAssistStatus');
  if (!preview || !status) return;
  if (!pendingLookupAssist) {
    preview.innerHTML = '';
    status.textContent = backendInfo.ai_enabled
      ? 'Ajoute des mots-clés de recherche sans modifier les faits du produit.'
      : 'La recherche par nom et code-barres reste disponible.';
    return;
  }
  status.textContent = 'Aide client generee. Elle sera sauvegardee avec ce produit.';
  preview.innerHTML = `
    ${pendingLookupAssist.search_terms ? `<div class="barcode-text">Mots-clés clients: ${esc(pendingLookupAssist.search_terms)}</div>` : ''}
    ${pendingLookupAssist.usage_notes ? `<div class="desc-text">${esc(pendingLookupAssist.usage_notes)}</div>` : ''}
    ${pendingLookupAssist.alternative_suggestions ? `<div class="barcode-text">Alternatives possibles: ${esc(pendingLookupAssist.alternative_suggestions)}</div>` : ''}
  `;
}

async function lookupScanFromInput(force=false, barcodeOverride='') {
  if (!requireEditorSession('utiliser le scan')) return;
  const barcode = String(barcodeOverride || document.getElementById('scanInput').value || '').trim();
  const div = document.getElementById('scanResult');
  if (!barcode) return;
  if (document.getElementById('scanInput').value.trim() !== barcode) setScannedBarcode(barcode);
  if (scanSaving || (!force && barcode === lastLookedUpBarcode)) return;
  if (window.hasActiveCamera?.() && cameraUsageMode === 'scan') holdScan();
  resetScanLookup();
  if (!/^\d{6,14}$/.test(barcode)) {
    div.innerHTML = '<div class="msg error">Vérifiez le code-barres complet.</div>';
    return;
  }
  activeLookupBarcode = barcode;
  scanTarget = currentScanTarget();
  lastLookedUpBarcode = barcode;

  // Require rayon context
  if (!rayonCtx.aisle || !rayonCtx.shelf) {
    div.innerHTML = `<div class="msg error" style="font-weight:600">
      Choisissez une allée et une tablette, puis vérifiez le code.
    </div>`;
    return;
  }

  // Find all entries with this barcode in the local cache
  const candidates = barcodeExactVariants(barcode);
  const allMatches = allProductsCache.filter(p => candidates.has(p.barcode));

  const atCurrentRayon = allMatches.find(p =>
    String(p.aisle) === rayonCtx.aisle && p.side === rayonCtx.side &&
    String(p.section || '1') === rayonCtx.section && String(p.shelf) === rayonCtx.shelf
  );

  if (atCurrentRayon) {
    // Already on this shelf — but allow adding it AGAIN (a second facing/spot on
    // the same tablette is valid). Offer a one-tap "add again" at the next spot.
    const againPos = nextRayonPosition();
    div.innerHTML = `<div class="card" style="border-left:4px solid #16a34a;padding:12px 16px">
      <div style="font-size:12px;font-weight:700;color:#16a34a;margin-bottom:4px">✓ Déjà sur ce rayon — Position ${esc(atCurrentRayon.position)}</div>
      <div class="name">${esc(atCurrentRayon.name)}</div>
      ${atCurrentRayon.brand ? `<div class="barcode-text">${esc(atCurrentRayon.brand)}</div>` : ''}
      ${scanPlanoControlsHtml()}
      <div class="btn-row" style="margin-top:8px">
        <button class="btn" onclick="addProductToCurrentRayon(${atCurrentRayon.id},'${againPos}')">+ Ajouter encore ici — Pos. ${againPos}</button>
      </div>
    </div>`;
    if (navigator.vibrate) navigator.vibrate([40, 20, 40]);
    // Resume scanning shortly (so a stray re-scan isn't stuck), but keep the
    // "Ajouter encore" button visible so they can add another facing anytime.
    const version = scanLookupVersion;
    window.setTimeout(() => {
      if (version === scanLookupVersion && !scanSaving && cameraUsageMode === 'scan') {
        lastLookedUpBarcode = '';
        resumeScanning();
      }
    }, 2500);
    return;
  }

  if (allMatches.length > 0) {
    // Found at other location(s) — offer multi-location options
    currentScanProduct = allMatches[0];
    allMatches.forEach(p => reviewedScanPositions.set(p.id, placementIdentity(p)));
    const nextPos = nextRayonPosition();
    const otherLocs = allMatches.map(p =>
      `<div class="barcode-text">→ Allée ${esc(p.aisle)} — ${esc(sideStaffLabel(p.side))} — Section ${esc(p.section||'1')} — Tablette ${esc(p.shelf)} — Pos. ${esc(p.position)}</div>
       <button class="btn btn-outline btn-inline" onclick="moveProductToCurrentRayon(${p.id},'${nextPos}')">Déplacer depuis cette position</button>`
    ).join('');
    div.innerHTML = `<div class="card">
      <div class="pill">Produit trouvé — autre emplacement</div>
      ${allMatches[0].image_url ? `<img class="lookup-image" src="${esc(allMatches[0].image_url)}" alt="" style="margin-top:8px">` : ''}
      <div class="name" style="margin-top:8px">${esc(allMatches[0].name)}</div>
      ${allMatches[0].brand ? `<div class="barcode-text">${esc(allMatches[0].brand)}</div>` : ''}
      ${allMatches[0].description ? `<div class="desc-text">${esc(allMatches[0].description)}</div>` : ''}
      <div style="margin-top:8px;padding:8px;background:#f8fafc;border-radius:8px">
        <div style="font-size:11px;font-weight:700;color:#64748b;margin-bottom:4px">EMPLACEMENT(S) ACTUEL(S)</div>
        ${otherLocs}
      </div>
      <div class="msg info" style="margin-top:8px">Rayon cible: <strong>${esc(rayonLabel())} — Pos. ${nextPos}</strong></div>
      ${scanPlanoControlsHtml()}
      <div class="btn-row">
        <button class="btn" onclick="addProductToCurrentRayon(${allMatches[0].id},'${nextPos}')">+ Ajouter ici aussi</button>
      </div>
    </div>`;
    return;
  }

  // Not in DB anywhere — online lookup form
  showOnlineLookupForm(barcode);
}

function reviseScanDetails(identityChanged) {
  pendingLookupAssist = null;
  renderLookupAssistPreview();
  if (!identityChanged || !pendingLookupProduct) return;
  const description = document.getElementById('scanProductDescription');
  if (description.value === pendingLookupProduct.description) description.value = '';
  pendingLookupProduct = null;
  document.getElementById('scanConfirmMatch')?.parentElement.remove();
  document.getElementById('lookupImageWrap').textContent = '';
  document.getElementById('lookupSource').textContent = '';
  document.getElementById('lookupStatus').textContent = 'Fiche corrigée manuellement. Vérifiez les détails sur l’emballage.';
}

function showOnlineLookupForm(barcode) {
  const div = document.getElementById('scanResult');
  currentScanProduct = null;
  pendingLookupProduct = null;
  pendingLookupAssist = null;
  div.innerHTML = `<div class="card">
    <div class="pill">Nouveau produit</div>
    <div id="lookupStatus" class="msg info">Recherche de la fiche produit…</div>
    <div style="display:flex;gap:10px;align-items:flex-start;margin-top:10px">
      <div id="lookupImageWrap"></div>
      <div style="flex:1">
        <div class="field">
          <label class="label" for="scanProductName">Nom du produit</label>
          <input type="text" id="scanProductName" oninput="reviseScanDetails(true)" value="" placeholder="Nom a confirmer"/>
        </div>
        <div class="field">
          <label class="label" for="scanProductBrand">Marque</label>
          <input type="text" id="scanProductBrand" oninput="reviseScanDetails(true)" value="" placeholder="Marque"/>
          <div class="tool-row" style="margin-top:4px;gap:4px">
            <button class="btn btn-outline btn-inline" style="font-size:11px;padding:2px 8px;border-color:#c8102e;color:#c8102e" onclick="document.getElementById('scanProductBrand').value='Biomedic';reviseScanDetails(true)">★ Biomedic</button>
            <button class="btn btn-outline btn-inline" style="font-size:11px;padding:2px 8px;border-color:#c8102e;color:#c8102e" onclick="document.getElementById('scanProductBrand').value='Essentiel';reviseScanDetails(true)">★ Essentiel</button>
          </div>
        </div>
      </div>
    </div>
    <div class="field">
      <label class="label" for="scanProductDescription">Description</label>
      <input type="text" id="scanProductDescription" oninput="reviseScanDetails(false)" value="" placeholder="Description"/>
    </div>
    ${scanPlanoControlsHtml()}
    <div id="lookupSource" class="barcode-text"></div>
    <div class="tool-row">
      <button class="btn btn-outline btn-inline" onclick="generateLookupAssist()">Générer aide client (IA)</button>
      <span id="lookupAssistStatus" class="small"></span>
    </div>
    <div id="lookupAssistPreview"></div>
    <div class="msg info">Emplacement: <strong>${esc(rayonLabel())}</strong> — Pos. <strong>${nextRayonPosition()}</strong></div>
    <div class="btn-row">
      <button class="btn" onclick="confirmNewProduct()">Enregistrer ici</button>
      <button class="btn btn-outline" onclick="confirmUnknownProduct()">Ajouter à identifier</button>
    </div>
  </div>`;
  renderLookupAssistPreview();
  hydrateOnlineLookup(barcode);
}

async function hydrateOnlineLookup(barcode) {
  const version = scanLookupVersion;
  const controller = new AbortController();
  const timeoutId = window.setTimeout(() => controller.abort(), 9000);
  let lookupProduct = null;
  try {
    const lookupData = await apiLookupOnline(barcode, controller.signal);
    if (lookupData.found) lookupProduct = lookupData.product;
  } catch (e) {}
  window.clearTimeout(timeoutId);
  if (version !== scanLookupVersion || activeLookupBarcode !== barcode || scanSaving) return;
  const status = document.getElementById('lookupStatus');
  if (!status) return;
  if (lookupProduct) {
    const manuallyEdited = ['scanProductName','scanProductBrand','scanProductDescription']
      .some(id => document.getElementById(id).value.trim());
    if (manuallyEdited) {
      status.textContent = 'Saisie manuelle conservée. Vérifiez les informations sur l’emballage.';
      return;
    }
    pendingLookupProduct = lookupProduct;
    if (!document.getElementById('scanProductName').value.trim()) document.getElementById('scanProductName').value = lookupProduct.name || '';
    if (!document.getElementById('scanProductBrand').value.trim()) document.getElementById('scanProductBrand').value = lookupProduct.brand || '';
    if (!document.getElementById('scanProductDescription').value.trim()) document.getElementById('scanProductDescription').value = lookupProduct.description || '';
    if (lookupProduct.unverified_suggestion || lookupProduct.verification_status === 'requires_review') {
      const approval = document.createElement('label');
      approval.className = 'lookup-approval';
      approval.innerHTML = '<input id="scanConfirmMatch" type="checkbox"> Fiche externe conforme à cet emballage';
      document.getElementById('lookupSource').after(approval);
    }
    status.className = 'msg info';
    status.textContent = `${lookupProduct.source || 'Fiche proposée'} · À confirmer sur l’emballage.`;
    const sourceUrl = safeHttpUrl(lookupProduct.source_url);
    const imageUrl = safeHttpUrl(lookupProduct.image_url);
    document.getElementById('lookupSource').innerHTML = sourceUrl ? `Source: <a href="${esc(sourceUrl)}" target="_blank" rel="noopener noreferrer">${esc(sourceUrl)}</a>` : '';
    if (imageUrl) document.getElementById('lookupImageWrap').innerHTML = `<img class="lookup-image" src="${esc(imageUrl)}" alt="Image produit">`;
  } else {
    pendingLookupProduct = null;
    status.className = 'msg error';
    status.textContent = 'Fiche indisponible. Saisissez le nom indiqué sur l’emballage.';
  }
}

async function generateLookupAssist() {
  const status = document.getElementById('lookupAssistStatus');
  const payload = currentLookupAssistPayload();
  if (!payload.name && !payload.description) {
    if (status) status.textContent = 'Entrez au moins un nom ou une description avant de lancer l aide client.';
    return;
  }
  if (status) status.textContent = 'Generation en cours...';
  const version = scanLookupVersion;
  const result = await apiGenerateProductAssist(payload);
  if (version !== scanLookupVersion || JSON.stringify(payload) !== JSON.stringify(currentLookupAssistPayload())) return;
  if (!result.success || !result.assist) {
    pendingLookupAssist = null;
    renderLookupAssistPreview();
    if (status) status.textContent = result.error || 'Aide client indisponible.';
    return;
  }
  pendingLookupAssist = result.assist;
  // Generated assistance is separate from the exact product description.
  renderLookupAssistPreview();
}

// Hide the "underneath plano product" field when the item IS plano (a plano
// product has nothing hidden under it). Shown by default (scan = hors-plano).
function toggleScanPlanoFields() {
  const isPlano = document.getElementById('scanIsPlano')?.checked;
  const wrap = document.getElementById('scanUnderneathWrap');
  if (wrap) wrap.style.display = isPlano ? 'none' : '';
}

// Reusable PLANO / hors-plano + "produit plano caché dessous" controls, shown on
// EVERY add screen (new product, found-elsewhere, already-here). Only one add
// screen is visible at a time, so the shared ids are safe.
function scanPlanoControlsHtml() {
  return `<div class="field" style="margin-top:6px">
      <label style="display:flex;align-items:center;gap:8px;font-size:13px;cursor:pointer">
        <input type="checkbox" id="scanIsPlano" onchange="toggleScanPlanoFields()"/> 📋 Fait partie du planogramme (PLANO)
      </label>
    </div>
    <div class="field" id="scanUnderneathWrap" style="margin-top:2px">
      <label class="label" for="scanUnderneath" style="font-size:12px">🔄 Produit plano caché dessous (UPC ou nom — optionnel)</label>
      <input type="text" id="scanUnderneath" value="" placeholder="Vide s'il n'y en a pas"/>
    </div>`;
}

// Read the plano/underneath choices from whichever add screen is showing.
function readScanPlano() {
  return {
    is_plano: document.getElementById('scanIsPlano')?.checked ? 1 : 0,
    underneath_label: document.getElementById('scanUnderneath')?.value.trim() || '',
  };
}

async function confirmNewProduct() {
  if (!requireEditorSession('ajouter un produit')) return;
  const barcode = document.getElementById('scanInput').value.trim();
  const name = document.getElementById('scanProductName')?.value.trim() || `A identifier - ${barcode}`;
  const brand = document.getElementById('scanProductBrand')?.value.trim() || '';
  const description = document.getElementById('scanProductDescription')?.value.trim() || '';
  if (!barcode) {
    document.getElementById('scanResult').insertAdjacentHTML('beforeend', '<div class="msg error">Code requis.</div>');
    return;
  }
  const approval = document.getElementById('scanConfirmMatch');
  if (pendingLookupProduct && approval && !approval.checked) {
    approval.focus();
    document.getElementById('lookupStatus').textContent = 'Confirmez la fiche ou enregistrez le code seul.';
    return;
  }
  const pos = nextRayonPosition();
  const data = await savePlacement({
    name, brand, description,
    image_url: pendingLookupProduct?.image_url || '',
    source_url: pendingLookupProduct?.source_url || '',
    // Carry the auto-enriched fields the online lookup (and AI) produced.
    search_terms: pendingLookupAssist?.search_terms || pendingLookupProduct?.search_terms || '',
    usage_notes: pendingLookupAssist?.usage_notes || pendingLookupProduct?.usage_notes || '',
    alternative_suggestions: pendingLookupAssist?.alternative_suggestions || pendingLookupProduct?.alternative_suggestions || '',
    barcode,
    // Familiprix pharmacy code from the planogram catalogue, attached to the UPC.
    product_code: pendingLookupProduct?.product_code || '',
    is_plano: document.getElementById('scanIsPlano')?.checked ? 1 : 0,
    underneath_label: document.getElementById('scanUnderneath')?.value.trim() || '',
    aisle: rayonCtx.aisle, side: rayonCtx.side, section: rayonCtx.section || '1',
    shelf: rayonCtx.shelf, position: pos
  });
  if (!data) return;
  if (data.success !== false && !data.error) {
    if (data.product) upsertCachedProduct(normalizeProduct(data.product));
    // The server already returned the updated row (upserted above) — no need to
    // re-download the whole product list. This keeps rapid scanning instant and
    // cool on phones; the periodic soft refresh resyncs anything else.
    finishConfirmed(`"${name}" enregistré à ${rayonLabel()} — Pos. ${pos}.`, brand, pos);
  } else {
    document.getElementById('scanResult').innerHTML = `<div class="msg error">${esc(data.error || 'Erreur pendant l’ajout.')}</div>`;
  }
}

async function confirmUnknownProduct() {
  if (!requireEditorSession('ajouter un produit')) return;
  const barcode = document.getElementById('scanInput').value.trim();
  if (!barcode) return;
  const pos = nextRayonPosition();
  const placeholderName = `A identifier - ${barcode}`;
  const data = await savePlacement({
    name: placeholderName, brand: '',
    description: '', image_url: '', source_url: '',
    search_terms: '', usage_notes: '', alternative_suggestions: '',
    barcode,
    is_plano: document.getElementById('scanIsPlano')?.checked ? 1 : 0,
    underneath_label: document.getElementById('scanUnderneath')?.value.trim() || '',
    aisle: rayonCtx.aisle, side: rayonCtx.side, section: rayonCtx.section || '1',
    shelf: rayonCtx.shelf, position: pos
  });
  if (!data) return;
  if (data.success !== false && !data.error) {
    if (data.product) upsertCachedProduct(normalizeProduct(data.product));
    // The server already returned the updated row (upserted above) — no need to
    // re-download the whole product list. This keeps rapid scanning instant and
    // cool on phones; the periodic soft refresh resyncs anything else.
    finishConfirmed(`"${placeholderName}" ajouté à ${rayonLabel()} — Pos. ${pos}.`, '', pos);
  } else {
    document.getElementById('scanResult').innerHTML = `<div class="msg error">${esc(data.error || 'Erreur pendant l’ajout.')}</div>`;
  }
}

function finishConfirmed(message, brand, filledPos) {
  resetScanLookup();
  document.getElementById('scanInput').value = '';
  persistScanDraft();
  lastLookedUpBarcode = '';
  activeLookupBarcode = '';
  currentScanProduct = null;
  pendingLookupProduct = null;
  pendingLookupAssist = null;
  const homeTip = isHomeBrand(brand)
    ? `<div class="msg warning" style="margin-top:6px">★ Marque maison — tablette 2 ou 3, positions 1-3 recommandées.</div>`
    : '';
  document.getElementById('scanResult').innerHTML = `<div class="msg success">${esc(message)}</div>${homeTip}`;
  // When the tablette is now full, jump to the next tablette/section automatically
  // (it refreshes the badge/list itself). Otherwise just refresh in place.
  const advanced = (filledPos != null) && maybeAdvanceRayon(filledPos);
  if (advanced) {
    const sp = document.getElementById('rayonStartPos'); if (sp) sp.value = '';  // new tablette → back to auto
  } else {
    if (filledPos != null) bumpRayonStartPos(filledPos);
    refreshRayonList();
    updateRayonCtx(); // refresh P→N indicator in badge
  }
  if (cameraUsageMode === 'scan') {
    resetCameraCandidate();
    resumeScanning();
    focusScanInput();
  }
}

window.AppScan = { lookupScanFromInput, updateRayonCtx, updateRayonSideOptions, refreshRayonList, finishConfirmed };
