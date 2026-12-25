(() => {
  const vision = window.ShelfVision;
  function pixels(image) {
    const canvas = document.createElement('canvas');
    const w = image.naturalWidth || image.width, h = image.naturalHeight || image.height;
    const scale = Math.min(1,480/Math.max(w,h));
    canvas.width = Math.max(1,Math.round(w*scale));
    canvas.height = Math.max(1,Math.round(h*scale));
    const ctx = canvas.getContext('2d');
    ctx.drawImage(image,0,0,canvas.width,canvas.height);
    return ctx.getImageData(0,0,canvas.width,canvas.height);
  }

  async function readPhoto(file) {
    if (file.size > 24*1024*1024) throw new Error('Photo trop volumineuse (24 Mo maximum).');
    const url = URL.createObjectURL(file);
    const image = new Image();
    try {
      image.src = url;
      await image.decode();
      const scale = Math.min(1,1280/Math.max(image.width,image.height));
      const canvas = document.createElement('canvas');
      canvas.width = Math.round(image.width*scale);
      canvas.height = Math.round(image.height*scale);
      if (Math.min(canvas.width,canvas.height)<100) throw new Error('Photo trop petite.');
      const ctx = canvas.getContext('2d');
      ctx.drawImage(image,0,0,canvas.width,canvas.height);
      let jpeg = canvas.toDataURL('image/jpeg',0.82);
      if (jpeg.length>1200000) jpeg = canvas.toDataURL('image/jpeg',0.64);
      if (jpeg.length>1200000) throw new Error('Photo trop volumineuse.');
      return {jpeg, frame:pixels(canvas)};
    } finally { URL.revokeObjectURL(url); }
  }

  function line(layer, index, height, slope=0) {
    const node = document.createElement('div');
    node.className = 'shelf-marker';
    node.style.top = height/10 + '%';
    node.style.setProperty('--angle', Math.atan(slope)+'rad');
    const badge = document.createElement('span');
    badge.textContent = 'T'+(index+1);
    node.append(badge);
    layer.append(node);
    return node;
  }

  function editor(root, changed) {
    const get = selector=>root.querySelector(selector);
    const [camera,file] = root.querySelectorAll('input');
    const state = get('[data-state]'), layer = get('.shelf-lines');
    const review = get('[data-review]'), img = get('img'), plus = get('[data-plus]');
    const modes = get('.photo-modes'), verify = get('[data-verify]');
    let current, rows = [], slopes = [], original, revision = 0, busy = false;
    let reference = false, verified = false;
    const needsReview = () => !reference && (rows.length<2 || (original?.uncertain && !verified));
    function clear() {
      revision++;
      current = null;
      busy = false;
      original = null;
      reference = verified = false;
      rows = [];
      slopes = [];
      modes.hidden = true;
      state.removeAttribute('data-checked');
      state.textContent = '';
      img.removeAttribute('src');
      layer.replaceChildren();
      review.hidden = get('[data-remove]').hidden = true;
    }
    function updateStatus() {
      verify.hidden = !needsReview() || rows.length<2;
      verify.textContent = 'Confirmer les '+rows.length+' tablettes';
      state.toggleAttribute('data-checked', reference || verified);
      if (reference) state.textContent = 'Repère visuel uniquement · Aucun calcul de tablettes';
      else if (rows.length<2) state.textContent = 'Détection insuffisante · Accroches ou présentoir : photo repère';
      else if (verified) state.textContent = rows.length+' tablettes confirmées';
      else if (needsReview()) state.textContent = rows.length+' lignes possibles · Vérifiez les niveaux manquants et les accroches.';
      else state.textContent = rows.length+' tablettes · À vérifier';
      changed();
    }
    function render() {
      verified = false;
      modes.hidden = false;
      get('[data-rails]').setAttribute('aria-pressed', String(!reference));
      get('[data-reference]').setAttribute('aria-pressed', String(reference));
      layer.hidden = get('[data-tools]').hidden = reference;
      layer.replaceChildren();
      rows.forEach((y,i)=>{
        const item = line(layer,i,y,slopes[i]);
        const handle = item.firstChild;
        handle.tabIndex = 0;
        handle.setAttribute('role','slider');
        handle.setAttribute('aria-label','Bord de la tablette '+(i+1));
        handle.setAttribute('aria-orientation','vertical');
        function bounds(index) {
          const min = (rows[index-1] ?? 0)+10, max = (rows[index+1] ?? 1010)-10;
          const slider = layer.children[index].firstChild;
          slider.setAttribute('aria-valuemin',1000-max);
          slider.setAttribute('aria-valuemax',1000-min);
          return {min,max};
        }
        bounds(i);
        handle.setAttribute('aria-valuenow',1000-y);
        function move(value) {
          if (handle.closest('fieldset')?.disabled) return;
          const {min,max} = bounds(i);
          rows[i] = Math.max(min, Math.min(max,Math.round(value)));
          if (i>0) bounds(i-1);
          if (i+1<rows.length) bounds(i+1);
          item.style.top = rows[i]/10+'%';
          handle.setAttribute('aria-valuenow',1000-rows[i]);
          verified = false;
          updateStatus();
        }
        handle.onkeydown = e=>{
          if (!['ArrowUp','ArrowDown'].includes(e.key)) return;
          e.preventDefault();
          move(rows[i]+(e.key==='ArrowUp' ? -5 : 5));
        };
        handle.onpointerdown = e=>{
          const box = layer.getBoundingClientRect(), start = rows[i];
          handle.setPointerCapture(e.pointerId);
          handle.onpointermove = event=>{
            if (event.pointerId===e.pointerId) move(start+(event.clientY-e.clientY)*1000/box.height);
          };
          handle.onlostpointercapture = ()=>{handle.onpointermove=null;};
        };
        const remove = document.createElement('button');
        remove.type = 'button';
        remove.title = 'Retirer la ligne T'+(i+1);
        remove.setAttribute('aria-label',remove.title);
        remove.innerHTML = '<svg class="icon" aria-hidden="true"><use href="/static/vendor/controls.svg#x"/></svg>';
        remove.onclick = ()=>{ rows.splice(i,1); slopes.splice(i,1); render(); };
        item.append(remove);
      });
      plus.disabled = rows.length>=20;
      updateStatus();
    }
    function detect() {
      rows = [...original.rows];
      slopes = [...original.slopes];
      render();
    }
    get('[data-rails]').onclick = ()=>{ if (reference) {reference=false; render();} };
    get('[data-reference]').onclick = ()=>{ if (!reference) {reference=true; render();} };
    verify.onclick = ()=>{ verified=true; updateStatus(); };
    function insert(height) {
      if (reference || rows.length>=20 || root.closest('fieldset')?.disabled) return;
      const y = Math.max(10,Math.min(1000,Math.round(height)));
      if (rows.some(v=>Math.abs(v-y)<10)) return;
      const index = rows.filter(v=>v<y).length;
      rows.splice(index,0,y);
      slopes.splice(index,0,0);
      render();
    }
    layer.onclick = e=>{
      if (e.target!==layer) return;
      const box = layer.getBoundingClientRect();
      insert(1000*(e.clientY-box.top)/box.height);
    };
    plus.onclick = ()=>{
      const bounds = [0,...rows,1000];
      let gap = 0;
      for (let i=1;i<bounds.length-1;i++) {
        if (bounds[i+1]-bounds[i] > bounds[gap+1]-bounds[gap]) gap=i;
      }
      insert((bounds[gap]+bounds[gap+1])/2);
    };
    get('[data-again]').onclick = detect;
    get('[data-remove]').onclick = ()=>{ clear(); changed(); };
    get('[data-take]').onclick = ()=>camera.click();
    get('[data-pick]').onclick = ()=>file.click();
    for (const input of [camera,file]) input.onchange = async()=>{
      const selected = input.files[0];
      input.value = '';
      if (!selected) return;
      clear();
      const id = revision;
      busy = true;
      state.textContent = 'Analyse des tablettes…';
      changed();
      try {
        const result = await readPhoto(selected);
        if (id!==revision) return;
        current = result;
        img.src = result.jpeg;
        review.hidden = get('[data-remove]').hidden = false;
        original = vision.detect(result.frame);
        busy = false;
        detect();
      } catch (error) {
        if (id!==revision) return;
        clear();
        state.textContent = error.name==='Error' ? error.message : 'Photo illisible. Réessayez.';
        changed();
      }
    };
    return {clear, busy:()=>busy, image:()=>current?.jpeg, needsReview, reference:()=>reference,
      geometry:()=>reference ? {reference:true} : {markers:[...rows],slopes:[...slopes]},
      focus:()=> (verify.hidden ? modes : verify).scrollIntoView({block:'center'}),
      signatures:()=>vision.signatures(current.frame,rows)};
  }

  const dialog = document.getElementById('section-photo-dialog');
  if (!dialog) {
    const local = editor(document.querySelector('.photo-test .shelf-capture'),()=>{});
    window.addEventListener('pagehide',local.clear);
    return;
  }
  const get = selector=>dialog.querySelector(selector);
  const original = get('[data-original]'), image = original.querySelector('img');
  const message = get('[data-message]'), field = get('fieldset'), save = get('[data-save]');
  let context, generation = 0;
  const replacement = editor(get('.shelf-capture'),()=>{
    const diff = get('[data-differences]');
    diff.textContent = '';
    save.disabled = true;
    if (!context || !replacement.image()) return;
    if (replacement.reference()) {
      save.disabled = false;
      return;
    }
    const n = replacement.geometry().markers.length;
    if (n !== context.sizes.length) {
      diff.textContent = 'Plan : '+context.sizes.length+' tablettes. Photo : '+n+'. Vérifiez les lignes.';
      return;
    }
    save.disabled = replacement.needsReview();
    if (context.before) {
      if (context.before.length!==n) {
        diff.textContent = 'Comparaison impossible : le nombre de tablettes a changé.';
        return;
      }
      const changed = vision.changes(context.before,replacement.signatures());
      diff.textContent = changed?.length ? 'Différences visuelles à vérifier : T'+changed.join(', T') :
        'Aucune différence marquée détectée.';
    }
  });
  function close() {
    generation++;
    if (dialog.open) dialog.close();
    context = null;
    original.hidden = field.hidden = save.disabled = true;
    field.disabled = false;
    image.removeAttribute('src');
    original.querySelector('.shelf-lines').replaceChildren();
    get('[data-differences]').textContent = message.textContent = '';
    replacement.clear();
  }
  async function open(location) {
    if (!isUnlocked()) return;
    close();
    const id = generation;
    const {aisle, side, section, shelf, position} = location;
    const params = new URLSearchParams({aisle,side,section});
    if (shelf) {
      params.set('shelf',shelf);
      params.set('position',position);
      params.set('product_id',location.id);
      params.set('barcode',location.barcode);
    }
    const path = '/api/planograms/photo?' + params;
    get('#section-photo-title').textContent = 'Allée '+aisle+' · '+sideDisplayLabel(side)+' · S'+section;
    dialog.showModal();
    message.textContent = 'Chargement…';
    try {
      const {res,data} = await apiFetch(path);
      if (id!==generation) return;
      if (!res.ok) throw new Error(data.error || 'Photo indisponible.');
      context = {...data,path,location};
      message.textContent = data.photo ? '' : 'Aucune photo enregistrée.';
      if (data.photo) {
        image.src = data.photo;
        await image.decode();
        if (id!==generation) return;
        if (!data.reference) context.before = vision.signatures(pixels(image),data.markers);
        get('[data-date]').textContent = 'Photo du '+new Date(data.version).toLocaleDateString('fr-CA');
        original.hidden = false;
        const layer = original.querySelector('.shelf-lines');
        data.markers.forEach((y,i)=>line(layer,i,y,data.slopes[i]));
        if (shelf && !data.placement_current) {
          message.textContent = 'Emplacement modifié. Actualisez la recherche.';
        } else if (data.stale) {
          message.textContent = 'Plan modifié depuis la photo. Emplacement à vérifier.';
        } else if (data.reference) {
          message.textContent = 'Photo repère · Position non estimée';
        } else if (shelf && data.sizes[shelf-1]>=position && !dirtyLayoutAisles.has(aisle)) {
          const area = document.createElement('div');
          area.className = 'photo-position';
          const offset = ((position-0.5)/data.sizes[shelf-1]-0.5)*1000*image.naturalWidth/image.naturalHeight;
          const edge = i=>i<0 ? 0 : Math.min(1000,Math.max(0,data.markers[i]+offset*data.slopes[i]));
          const top = edge(shelf-2);
          area.style.top = top/10+'%';
          area.style.height = Math.max(0,edge(shelf-1)-top)/10+'%';
          area.style.left = ((position-1)*100/data.sizes[shelf-1])+'%';
          area.style.width = 100/data.sizes[shelf-1]+'%';
          layer.append(area);
          message.textContent = 'T'+shelf+' · P'+position+' · Position approximative';
        }
      }
      field.hidden = _authState.role==='viewer' || Boolean(shelf);
      get('[data-delete]').hidden = !data.photo;
      save.textContent = data.photo ? 'Remplacer la photo' : 'Enregistrer la photo';
    } catch (e) {
      if (id===generation) message.textContent = e.message || 'Photo indisponible.';
    }
  }
  async function write(method) {
    if (!context || field.disabled) return;
    const {path,key,version,location} = context, id = generation;
    if (method==='DELETE' && !confirm('Supprimer la photo de cette section ?')) return;
    field.disabled = true;
    try {
      const body = method==='POST' ? {key,version,...replacement.geometry(),photo:replacement.image()} : {key,version};
      const {res,data} = await apiFetch(path,{method,headers:{'Content-Type':'application/json'},body:JSON.stringify(body)});
      if (generation!==id) return;
      if (!res.ok) throw new Error(data.error || 'Modification non confirmée.');
      await open(location);
    } catch (e) {
      if (generation===id) {field.disabled=false; message.textContent=e.message;}
    }
  }
  save.onclick = ()=>write('POST');
  get('[data-delete]').onclick = ()=>write('DELETE');
  get('[data-close]').onclick = dialog.oncancel = close;
  window.addEventListener('pagehide',close);
  document.addEventListener('click',e=>{
    const target = e.target.closest('[data-section-photo]');
    if (target) open(JSON.parse(target.dataset.sectionPhoto));
  });
  function button({aisle,side,section,shelf,position,id,barcode}) {
    if (!isUnlocked() || !['Gauche','Droite'].includes(side)) return '';
    const key = {aisle:String(aisle),side,section:Number(section||1),shelf:Number(shelf),position:Number(position),id,barcode};
    return '<button type="button" class="back-link" data-section-photo="'+esc(JSON.stringify(key))+'">'+
      uiIcon('camera')+' Photo de la section</button>';
  }
  window.SectionPhotos = {editor,button,close};
})();
