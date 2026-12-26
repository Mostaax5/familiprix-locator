// Section setup uses the public scanner, but writes only through the employee session.
(() => {
  const $ = id => document.getElementById('setup-' + id);
  const dialog = $('camera');
  const zooms = dialog.querySelectorAll('[data-factor]');
  const anchors = () => [...$('anchors').querySelectorAll('input')];
  let revision = 0, session = 0, readerId = 0, stop, proposal, receipt, uploading = false;
  const photo = window.SectionPhotos.editor($('inputs').querySelector('.shelf-capture'), invalidate);
  let empty = false;

  function text(tag, value) {
    const node = document.createElement(tag);
    node.textContent = value;
    return node;
  }
  function status(value, type = '') {
    $('status').textContent = value;
    $('status').className = type;
  }
  function invalidate() {
    const zones = photo.zoning();
    if (!zones) empty = false;
    $('source').hidden = !zones;
    $('empty').setAttribute('aria-pressed',String(empty));
    $('pdf').setAttribute('aria-pressed',String(!empty));
    $('anchors').hidden = empty;
    $('more').hidden = empty || anchors().length>=10;
    if (anchors().length>=2) {
      const titles = zones ? ['Produit de la première zone','Produit de la dernière zone']
        : ['Produit de la tablette du haut','Produit de la tablette du bas'];
      titles.forEach((title,i)=>{
        const row = $('anchors').children[i];
        row.querySelector('span').textContent = title;
        row.querySelector('button').setAttribute('aria-label','Scanner : '+title);
      });
    }
    revision++;
    proposal = receipt = null;
    $('receipt').hidden = $('result').hidden = $('correct').hidden = true;
    $('shelves').replaceChildren();
    $('summary').replaceChildren();
    status('');
  }
  async function api(path, options) {
    const {res, data} = await apiFetch(path, options);
    if (!res.ok || !data || typeof data !== 'object' || data.success === false) {
      const error = new Error(data?.error || 'Service indisponible. Réessayez.');
      error.status = res.status;
      throw error;
    }
    return data;
  }
  async function count() {
    const id = session;
    try {
      const data = await api('/api/planograms/library');
      if (session === id) $('count').textContent = data.total === 1 ? '1 planogramme indexé' : data.total + ' planogrammes indexés';
    } catch (e) {
      if (session === id) $('count').textContent = 'Bibliothèque indisponible';
    }
  }
  async function upload(files) {
    if (uploading || !files.length) return;
    const id = session;
    invalidate();
    uploading = $('upload').disabled = $('inputs').disabled = true;
    $('errors').replaceChildren();
    let added = 0, duplicates = 0, failed = 0;
    try {
      // Wait for the leased job before sending the next file, bounding both
      // database staging and memory on the store's small server.
      for (const [i, file] of files.entries()) {
        if (id !== session) return;
        $('progress').textContent = 'Analyse ' + (i+1) + '/' + files.length + ' · ' + file.name;
        const body = new FormData();
        body.append('file', file);
        body.append('library', '1');
        try {
          const path = '/api/import/planogram-parse';
          const job = await api('/api/import/planogram-library', {method:'POST', body});
          const deadline = Date.now() + 360000;
          let result;
          do {
            await new Promise(r => setTimeout(r, 1200));
            if (session !== id) return;
            if (Date.now() > deadline) throw new Error('Analyse non confirmée. Vérifiez la bibliothèque.');
            result = await api(path + '/status/' + job.job);
          } while (result.status === 'running');
          if (session !== id) return;
          if (result.duplicate) duplicates++;
          else added++;
        } catch (e) {
          if (session !== id) return;
          failed++;
          $('errors').append(text('div', file.name + ' : ' + e.message));
          if (!e.status || [401,403,409,429,503].includes(e.status)) {
            const remaining = files.length-i-1;
            if (remaining) $('errors').append(text('div', remaining + ' PDF non envoyés. Reprenez avec les fichiers restants.'));
            break;
          }
        }
      }
      $('progress').textContent = 'Ajouts : ' + added + ' · Doublons : ' + duplicates + ' · À vérifier : ' + failed;
      void count();
    } finally {
      if (id === session) uploading = $('upload').disabled = $('inputs').disabled = false;
    }
  }

  function closeCamera() {
    readerId++;
    stop?.();
    stop = null;
    if (dialog.open) dialog.close();
  }
  async function scan(input, title) {
    closeCamera();
    const id = readerId;
    $('camera-title').textContent = title;
    $('camera-status').textContent = 'Ouverture de la caméra…';
    $('light').hidden = true;
    $('pause').hidden = true;
    let paused = false;
    $('pause').textContent = 'Pause';
    $('pause').onclick = () => {
      paused = !paused;
      if (paused) stop.pause();
      else stop.resume();
      $('pause').textContent = paused ? 'Reprendre' : 'Pause';
      $('camera-status').textContent = paused ? 'Lecture en pause' : 'Cadrez un seul code-barres.';
    };
    dialog.showModal();
    try {
      const {startScanner} = await import('./catalogue/scanner.js');
      if (readerId !== id) return;
      stop = startScanner(dialog.querySelector('video'), code => {
        if (readerId !== id) return;
        input.value = code;
        invalidate();
        const next = anchors().find(a => !a.value.trim());
        if (!next) {
          closeCamera();
          void preview();
          return;
        }
        input = next;
        $('camera-title').textContent = input.closest('label').querySelector('span').textContent;
        $('camera-status').textContent = 'Lu : ' + code;
        paused = true;
        $('pause').textContent = 'Scanner le repère suivant';
      }, (message, ended) => {
        if (ended && readerId === id) $('pause').hidden = true;
        if (readerId === id) $('camera-status').textContent = message;
      }, controls => {
        $('pause').hidden = false;
        function zoom(value) {
          for (const z of zooms) z.setAttribute('aria-pressed', String(Number(z.dataset.factor) === value));
          controls.zoom(value);
        }
        for (const z of zooms) z.onclick = () => zoom(Number(z.dataset.factor));
        zoom(2);
        $('light').hidden = !controls.hasTorch;
        $('light').setAttribute('aria-pressed', 'false');
        $('light').onclick = () => {
          const on = $('light').getAttribute('aria-pressed') !== 'true';
          controls.torch(on);
          $('light').setAttribute('aria-pressed', String(on));
        };
      });
    } catch {
      if (readerId === id) $('camera-status').textContent = 'Caméra indisponible. Saisissez le code.';
    }
  }
  function anchor(title, extra = false) {
    const row = $('anchor').content.firstElementChild.cloneNode(true);
    const [camera, remove] = row.querySelectorAll('button');
    const input = row.querySelector('input');
    row.querySelector('span').textContent = title;
    camera.setAttribute('aria-label', 'Scanner : ' + title);
    camera.onclick = () => scan(input, title);
    input.onkeydown = e => {
      if (e.key !== 'Enter') return;
      e.preventDefault();
      const empty = anchors().find(a => !a.value.trim());
      if (empty) empty.focus();
      else void preview();
    };
    remove.hidden = !extra;
    remove.onclick = () => { invalidate(); row.remove(); $('more').hidden = false; };
    $('anchors').append(row);
    $('more').hidden = anchors().length >= 10;
    if (extra) input.focus();
  }
  function clearAnchors() {
    photo.clear();
    $('anchors').replaceChildren();
    anchor('Produit de la tablette du haut');
    anchor('Produit de la tablette du bas');
    invalidate();
  }
  function showMatch(data, request) {
    const meta = data.plano || {};
    const name = [meta.name, meta.number && 'Nº ' + meta.number, meta.version && 'v' + meta.version]
      .filter(Boolean).join(' · ') || 'Planogramme ' + data.source.slice(0,8);
    const sizes = data.positions;
    const total = sizes.reduce((n,v) => n+v, 0);
    const rows = sizes.map(() => []);
    for (const p of data.products) rows[p.tablette-data.first].push(p);
    const summary = $('summary');
    summary.append(text('strong', 'Allée ' + request.aisle + ' · ' + sideDisplayLabel(request.side) + ' · Section ' + request.section),
      text('div', request.empty ? 'Sans PDF · Section vide' : name + ' · PDF T' + data.first + ' à T' + data.last),
      text('div', sizes.length + (request.zones ? ' zones' : ' tablettes') + ' · ' + total + ' positions · ' + data.products.length + ' produits'));
    if (request.markers) {
      summary.append(text('div','Photo et PDF : ' + sizes.length + ' tablettes. La photo sera enregistrée avec la section.'));
    } else if (request.reference) {
      summary.append(text('div','Photo repère · Les niveaux proviennent uniquement du PDF et des codes scannés.'));
    }
    if (data.previous.length && data.previous.join() !== sizes.join()) {
      summary.append(text('div','Section vide · Positions actuelles par tablette : ' + data.previous.join(', ') +
        '. Nouvelles positions : ' + sizes.join(', ') + '.'));
    }
    rows.forEach((products,i) => {
      const zone = data.zones?.[i];
      const title = zone ? window.SectionZones.label(zone,i) + (request.empty ? '' : ' · PDF T'+(data.first+i)) : 'T'+(i+1);
      if (request.empty) {
        $('shelves').append(text('p',title+' · '+window.SectionZones.positionText(sizes[i])));
        return;
      }
      const detail = document.createElement('details');
      const header = text('summary',title + ' · ' + sizes[i] + (sizes[i] === 1 ? ' position' : ' positions') +
        ' · ' + products.length + (products.length === 1 ? ' produit' : ' produits'));
      header.append(text('small', products[0].name + (products.length > 1 ? ' → ' + products.at(-1).name : '')));
      detail.append(header);
      for (const p of products) {
        const scanned = request.scans.some(c => c.padStart(14,'0') === p.barcode.padStart(14,'0'));
        detail.append(text(scanned ? 'strong' : 'p', 'P' + p.position + ' · ' + p.name + ' · ' + p.barcode +
          (p.en_stock === false ? ' · Rupture PDF' : '') + (scanned ? ' · Repère' : '')));
      }
      $('shelves').append(detail);
    });
    $('confirm').textContent = request.empty ? 'Créer la section vide' : 'Confirmer cette section';
    $('result').hidden = false;
    proposal = {...request, preview:data.preview};
    $('result').scrollIntoView({block:'start'});
  }
  function submit(body) {
    return api('/api/planograms/section', {method:'POST', headers:{'Content-Type':'application/json'},
      body:JSON.stringify(body), timeoutMs:60000});
  }
  async function preview() {
    invalidate();
    const id = revision;
    const request = {aisle:$('aisle').value.trim(), side:$('side').value, section:Number($('section').value),
      empty, scans:empty ? [] : anchors().map(a => a.value.replace(/[\s-]/g,''))};
    if (!request.aisle) {
      $('aisle').focus();
      return status('Indiquez le nom ou le numéro de l’allée.', 'warning');
    }
    if (!request.scans.every(Boolean)) return status('Complétez les repères.', 'warning');
    if (photo.busy()) return status('Analyse de la photo en cours…');
    if (photo.image()) {
      if (photo.zoning() && photo.needsReview()) {
        photo.focus();
        return status('Terminez la zone ou corrigez les positions.', 'warning');
      }
      if (photo.needsReview()) {
        photo.focus();
        return status('Confirmez les tablettes ou choisissez « Photo repère ».', 'warning');
      }
      Object.assign(request,photo.geometry());
      if (empty && request.zones.some(z=>!z.positions)) {
        const missing = request.zones.findIndex(z=>!z.positions);
        return status('Zone '+(missing+1)+' : indiquez le nombre de positions sans PDF.', 'warning');
      }
    }
    if (dirtyLayoutAisles.has(request.aisle)) return status('Attendez la sauvegarde du plan.', 'warning');
    status(empty ? 'Vérification de la section…' : 'Recherche dans les planogrammes…');
    try {
      const data = await submit(request);
      if (revision !== id) return;
      if (data.state !== 'matched') {
        const mismatch = data.state === 'mismatch';
        $('correct').hidden = !mismatch;
        status(data.message + (mismatch ? ' Le plan reste inchangé.' : ''), 'warning');
        $(mismatch ? 'correct' : 'status').scrollIntoView({block:'nearest'});
        return;
      }
      status('');
      showMatch(data, request);
    } catch (e) {
      if (revision === id) status(e.message, 'warning');
    }
  }
  async function confirmSection() {
    if (!proposal || $('confirm').disabled) return;
    const request = proposal, id = session;
    if (dirtyLayoutAisles.has(request.aisle)) {
      invalidate();
      return status('Le plan a changé. Vérifiez la section de nouveau.', 'warning');
    }
    $('inputs').disabled = $('upload').disabled = $('confirm').disabled = true;
    status('Enregistrement…');
    try {
      const data = await submit({...request, confirm:true, photo:photo.image() || undefined});
      if (session !== id) return;
      const {aisle, side, section} = request;
      applyPlanogramImportResult(aisle,side,data);
      clearAnchors();
      receipt = request;
      status('Section ' + section + ' enregistrée · ' + (request.empty ? 'Prête pour le scan.' : data.imported + ' produits placés.'), 'saved');
      $('receipt').hidden = false;
      $('next').hidden = section >= 200;
      $('receipt').scrollIntoView({block:'nearest'});
      refreshPlanUi();
      if (!request.empty) void loadPlanogramHistory(true);
    } catch (e) {
      if (session === id) {
        invalidate();
        status('Enregistrement non confirmé. Vérifiez le plan. ' + e.message, 'warning');
      }
    } finally {
      if (session === id) $('inputs').disabled = $('upload').disabled = $('confirm').disabled = false;
    }
  }
  function reset() {
    session++;
    window.SectionPhotos.close();
    closeCamera();
    clearAnchors();
    uploading = $('inputs').disabled = $('upload').disabled = $('confirm').disabled = false;
    $('errors').replaceChildren();
    $('progress').textContent = $('count').textContent = $('aisle').value = '';
    $('aisles').replaceChildren();
    $('side').value = 'Gauche';
    $('section').value = '1';
  }
  $('inputs').oninput = invalidate;
  $('pdf').onclick = ()=>{empty=false; invalidate();};
  $('empty').onclick = ()=>{empty=true; invalidate();};
  $('upload').onclick = () => $('files').click();
  $('files').onchange = () => {
    const files = Array.from($('files').files);
    $('files').value = '';
    void upload(files);
  };
  $('close').onclick = closeCamera;
  dialog.oncancel = closeCamera;
  window.addEventListener('pagehide', closeCamera);
  $('more').onclick = () => { invalidate(); anchor('Autre produit de la section',true); };
  $('preview').onclick = preview;
  $('correct').onclick = () => $('inputs').querySelector('.shelf-capture').scrollIntoView({block:'start'});
  $('confirm').onclick = confirmSection;
  $('next').onclick = () => {
    $('section').value = String(receipt.section + 1);
    clearAnchors();
    $('inputs').scrollIntoView({block:'nearest'});
  };
  $('view').onclick = () => showImportedSection(receipt.aisle,receipt.side,receipt.section);
  clearAnchors();
  window.SectionSetup = {closeCamera, reset, open() {
    $('aisles').replaceChildren(...mapLayouts.map(row => new Option(row.aisle, row.aisle)));
    void count();
  }};
})();
