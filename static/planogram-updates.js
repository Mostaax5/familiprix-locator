(() => {
  const el = id => document.getElementById('update-' + id);
  const files = el('files'), pick = el('pick'), stop = el('stop'), apply = el('confirm');
  const status = el('status'), list = el('list');
  const clear = el('clear'), pending = [], seen = new Set();
  let ready = [], cancelled = false, running = false, processed = 0;
  const endpoint = '/api/import/planogram-update';
  function add(parent, tag, text, cls='') {
    const node = document.createElement(tag);
    node.textContent = text;
    node.className = cls;
    parent.append(node);
    return node;
  }
  async function api(path, body) {
    const options = !body ? {cache:'no-store'} : body instanceof FormData ?
      {method:'POST',body} : {method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(body)};
    const {res,data} = await apiFetch(path,options);
    if (!res.ok || !data?.success) throw new Error(data?.error || 'Analyse indisponible.');
    return data;
  }
  const slot = p => p ? 'S'+p[0]+' T'+p[1]+(p[2]?' P'+p[2]:'') : '';
  const selected = () => ready.filter(r => r.box.checked && !r.done);
  function summarize() {
    const count = selected().length;
    apply.disabled = !count;
    apply.textContent = 'Appliquer la sélection ('+count+')';
  }
  function display(row,job,data) {
    const {aisle,side,path,plano,changes,preview} = data;
    const title = [plano.name,plano.number && 'Nº '+plano.number,plano.version && 'v'+plano.version,
      data.previous && 'Version précédente : '+data.previous].filter(Boolean).join(' · ');
    if (title) add(row,'p',title);
    if (data.partial) {
      const {first,last,start,end}=data.partial;
      add(row,'p','Import partiel : tablettes '+first+' à '+last+' seulement (PDF : '+start+' à '+end+').','attention');
    }
    if (path) {
      const face = ({Gauche:'Côté A',Droite:'Côté B'})[side] || side;
      add(row,'div','Allée '+aisle+' · '+face+' · '+slot(path[0])+
        (path.length>1?' → '+slot(path[path.length-1]):'')+' · '+data.hits+'/'+data.total+' codes concordants');
    }
    if (changes?.length) {
      const info = add(row,'details','');
      const count = type => changes.filter(c=>c[0]===type).length;
      add(info,'summary',count('add')+' ajouts · '+count('move')+' déplacements · '+count('remove')+' retraits');
      info.ontoggle = () => {
        if (!info.open || info.childElementCount>1) return;
        for (const [type,name,code,from,to] of changes) {
          add(info,'div',({add:'Ajout',move:'Déplacement',remove:'Retrait'})[type]+' : '+name+' · '+code+
            ' · '+[slot(from),slot(to)].filter(Boolean).join(' → '));
        }
      };
    }
    if (!preview) return add(row,'p',data.message,'attention');
    const label = add(row,'label','Inclure cette mise à jour');
    const box = document.createElement('input');
    box.type='checkbox';
    box.disabled=true;
    label.prepend(box);
    const keys = path.map(p=>JSON.stringify([aisle,side,...p]));
    if (plano.number) keys.push('pdf:'+plano.number);
    ready.push({row,box,keys,job,preview,aisle,side,partial:data.partial,removals:changes.filter(c=>c[0]==='remove').length});
  }
  pick.onclick = () => files.click();
  clear.onclick = () => {
    if (running || pick.disabled) return;
    ready=[];
    processed=0;
    seen.clear();
    list.replaceChildren();
    clear.hidden=apply.hidden=true;
    status.textContent='Liste vidée. Les emplacements et la bibliothèque sont conservés.';
  };
  stop.onclick = () => {
    cancelled=true;
    pending.length=0;
    stop.disabled=pick.disabled=true;
    status.textContent='Fin du PDF en cours…';
  };
  files.onchange = () => {
    if (!pick.disabled) pending.push(...files.files);
    files.value='';
    if (!pending.length) return;
    if (running) {
      status.textContent='Analyse en cours · '+pending.length+' PDF en attente';
      return;
    }
    void analyse();
  };
  async function analyse() {
    running=true;
    cancelled=false;
    stop.hidden=stop.disabled=false;
    clear.hidden=apply.hidden=true;
    ready.forEach(r=>r.box.disabled=true);
    while (pending.length) {
      const file=pending.shift();
      processed++;
      status.textContent='Analyse '+processed+'/'+(processed+pending.length)+' · '+file.name;
      const row=add(list,'article','');
      add(row,'strong',file.name);
      try {
        const form=new FormData();
        form.append('file',file);
        const {job}=await api('/api/import/planogram-library',form);
        const start=Date.now();
        let result;
        for (;;) {
          await new Promise(r=>setTimeout(r,Date.now()-start<3000?400:1200));
          result=await api('/api/import/planogram-parse/status/'+job);
          if (result.status==='done') break;
          if (Date.now()-start>360000) throw new Error('Lecture trop longue. Réessayez plus tard.');
        }
        const key=JSON.stringify([result.digest,result.plano?.number,result.plano?.version]);
        if (result.digest && seen.has(key)) {
          add(row,'p','PDF déjà analysé dans cette liste.','attention');
          continue;
        }
        display(row,job,await api(endpoint,{job}));
        if (result.digest) seen.add(key);
      } catch(e) { add(row,'p',e.message,'attention'); }
    }
    const usage = new Map();
    for (const r of ready) for (const k of r.keys) usage.set(k,(usage.get(k)||0)+1);
    for (const r of ready) {
      r.box.disabled=false;
      const conflict=r.keys.some(k=>usage.get(k)>1);
      if (conflict && !r.warned) {
        r.warned=true;
        r.box.checked=false;
        add(r.row,'p','Même numéro ou tablettes communes : choisissez un seul PDF.','attention');
      } else if (!r.box.onchange) r.box.checked=!conflict && !r.partial;
      r.box.onchange=()=>{
        if (r.box.checked) for (const other of ready) {
          if (other!==r && other.keys.some(k=>r.keys.includes(k))) other.box.checked=false;
        }
        summarize();
      };
    }
    running=pick.disabled=clear.hidden=false;
    stop.hidden=true;
    apply.hidden=!ready.length;
    status.textContent=(cancelled?'Analyse arrêtée. ':'')+processed+' fichier(s) traité(s) · '+ready.length+' proposition(s). Aucun emplacement modifié.';
    summarize();
  }
  apply.onclick = async () => {
    const batch=selected();
    if (!batch.length || apply.disabled || running) return;
    if (!confirm('Mettre à jour '+batch.length+' PDF dans le plan actuel ? '+
        batch.reduce((n,r)=>n+r.removals,0)+' emplacement(s) seront retirés.')) return;
    clear.disabled=pick.disabled=apply.disabled=true;
    ready.forEach(r=>r.box.disabled=true);
    let n=0;
    for (const r of batch) {
      status.textContent='Mise à jour '+(n+1)+'/'+batch.length;
      try {
        if (dirtyLayoutAisles.has(r.aisle) || _layoutAutoSaveInFlight.has(r.aisle))
          throw new Error('Sauvegardez cette allée avant de réessayer.');
        const result=await api(endpoint,{job:r.job,preview:r.preview});
        n++;
        r.done=true;
        add(r.row,'p','Mise à jour enregistrée.');
        applyPlanogramImportResult(r.aisle,r.side,result);
      } catch(e) {
        add(r.row,'p',e.message+' Vérifiez le plan avant de relancer.','attention');
        break;
      }
    }
    status.textContent=n+'/'+batch.length+' mise(s) à jour enregistrée(s). Réanalysez les PDF restants avant tout autre changement.';
    apply.hidden=true;
    // The saved layout invalidates remaining previews. Allow fresh analysis.
    ready=[];
    seen.clear();
    clear.disabled=pick.disabled=false;
    if (n) {
      savePlanSnapshot();
      refreshPlanUi();
      void loadPlanogramHistory(true);
    }
  };
})();
