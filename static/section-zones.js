(() => {
  const names = {hooks:'Accroches', shelf:'Tablette', tray:'Plateau'};
  const label = (zone,index) => 'Z'+(index+1)+' · '+(zone.name || names[zone.kind]);
  const percent = n => n/10+'%';

  // Zones correspond to plan rows in employee-selected order. Hook order is
  // explicit; only a rectangle uses an estimate of equal-width positions.
  function draw(layer,zones,active=-1,position=0,choose=null) {
    layer.replaceChildren();
    zones.forEach((zone,index)=>{
      const selected = active===index;
      const mark = (x,y)=>{
        const el = document.createElement('div');
        el.className = 'zone-mark'+(selected?' active':'');
        el.style.left = percent(x);
        el.style.top = percent(y);
        layer.append(el);
        return el;
      };
      if (zone.kind==='hooks') {
        zone.points.forEach(([x,y],j)=>{
          const pin = mark(x,y);
          pin.classList.add('zone-pin');
          pin.textContent = selected ? j+1 : (index+1)+'.'+(j+1);
          if (choose) {
            pin.dataset.pin = j+1;
            pin.onclick = ()=>choose(index,j+1);
          }
          if (selected && j+1===position) pin.classList.add('photo-position');
        });
      } else {
        const [x,y,right,bottom] = zone.box;
        const area = mark(x,y);
        area.style.width = percent(right-x);
        area.style.height = percent(bottom-y);
        if (zone.slope) area.style.transform = 'skewY('+Math.atan(zone.slope)+'rad)';
        const title = document.createElement('span');
        title.textContent = 'Z'+(index+1);
        area.append(title);
        const count = zone.positions;
        if (selected && position>0 && position<=count) {
          const highlight = document.createElement('div');
          highlight.className = 'photo-position';
          highlight.style.left = (position-1)*100/count+'%';
          highlight.style.width = 100/count+'%';
          area.append(highlight);
        } else if (selected && count<=30) {
          for (let i=1;i<count;i++) {
            const line = document.createElement('i');
            line.className = 'zone-tick';
            line.style.left = i*100/count+'%';
            area.append(line);
          }
        }
      }
    });
  }

  function editor(root,changed,rails) {
    const get = selector=>root.querySelector(selector);
    const tools = get('.zone-tools'), config = get('.zone-config');
    const state = get('[data-state]'), picker = get('[data-zone]');
    const count = get('[data-count]'), name = get('[data-name]');
    const layer = get('.shelf-lines'), undo = get('[data-undo]');
    const hook = get('[data-hook]'), movePin = get('[data-move-pin]');
    const useRails = get('[data-use-rails]');
    const kinds = [...tools.querySelectorAll('[data-kind]')];
    let zones = [], active = 0, kind = 'hooks', corner = null, editing = false;
    const history = [];
    function remember() {
      // Store only coordinates, never the photo or pixel buffers.
      history.push(JSON.stringify({zones,active,kind}));
      if (history.length>30) history.shift();
    }
    function reset(saved=[]) {
      history.length = 0;
      zones = JSON.parse(JSON.stringify(saved));
      active = 0;
      kind = zones[0]?.kind || 'hooks';
      corner = null;
      editing = false;
    }
    function select(index) {
      active = index;
      kind = zones[index]?.kind || kind;
      corner = null;
      editing = false;
      render();
    }
    function incomplete() {
      return !zones.length || !!corner || editing ||
        zones.some(z=>!Number.isInteger(z.positions) || z.positions<0 || z.positions>500);
    }
    function feedback() {
      const moving = editing && kind==='hooks';
      movePin.setAttribute('aria-pressed', String(moving));
      if (moving) state.textContent = 'Nouvel emplacement · Accroche '+(Number(hook.value)+1);
      else if (corner) state.textContent = 'Coin opposé';
      else if (editing || !zones[active]) state.textContent = kind==='hooks'
        ? 'Emplacement de la prochaine accroche'
        : 'Premier coin · '+names[kind];
      else if (incomplete()) state.textContent = 'Nombre de positions invalide';
      else state.textContent = label(zones[active],active)+' · '+
        (zones[active].positions ? positionText(zones[active].positions) : 'Positions du plan');
      undo.disabled = !(history.length || corner || editing);
      draw(layer,zones,active);
      if (moving) layer.querySelectorAll('.zone-pin.active')[hook.value]?.classList.add('picked');
      if (corner) {
        const dot = document.createElement('div');
        dot.className = 'zone-mark zone-pin active';
        dot.style.left = percent(corner[0]);
        dot.style.top = percent(corner[1]);
        layer.append(dot);
      }
      changed();
    }
    function render() {
      const zone = zones[active];
      const n = rails().rows.length;
      useRails.hidden = !!zones.length || !!corner || !n;
      useRails.textContent = n===1 ? 'Reprendre la tablette' : 'Reprendre les '+n+' tablettes';
      config.hidden = !zone;
      picker.replaceChildren(...zones.map((z,i)=>new Option(label(z,i),i)));
      if (!zone) picker.add(new Option('Z'+(active+1)+' · '+names[kind],active));
      picker.value = String(active);
      for (const btn of kinds) btn.setAttribute('aria-pressed',String(btn.dataset.kind===kind));
      get('[data-new]').disabled = !zone || zones.length>=60;
      if (zone) {
        name.value = zone.name;
        count.value = zone.positions || '';
        count.disabled = kind==='hooks';
        get('[data-hook-tools]').hidden = kind!=='hooks';
        if (zone.points) {
          hook.replaceChildren(...zone.points.map((_,i)=>new Option('Accroche '+(i+1),i)));
          hook.value = String(zone.points.length-1);
        }
        get('[data-up]').disabled = active===0;
        get('[data-down]').disabled = active===zones.length-1;
        get('[data-redraw]').hidden = kind==='hooks';
      }
      feedback();
    }
    useRails.onclick = ()=>{
      if (zones.length) return;
      remember();
      // Leave large gaps available for hooks. These starter rectangles
      // are editable; they never infer the products or number of slots.
      const {rows,slopes} = rails();
      rows.forEach((bottom,i)=>{
        const top = Math.max(zones.at(-1)?.box[3] || 0, bottom-150);
        if (bottom-top>=15) zones.push({kind:'shelf',name:'',positions:0,box:[10,top,990,bottom],slope:slopes[i]});
      });
      select(0);
    };
    function tap(x,y) {
      if (root.closest('fieldset')?.disabled) return;
      const zone = zones[active];
      if (!zone && zones.length>=60) return;
      if (kind==='hooks') {
        if (!editing && zone?.points.length>=500) return;
        if (zones.some(z=>z.points?.some(([px,py])=>Math.abs(px-x)<8 && Math.abs(py-y)<8))) {
          state.textContent = 'Accroche déjà repérée.';
          return;
        }
        remember();
        if (!zone) zones.push({kind,name:'',points:[]});
        if (editing) {
          zone.points[Number(hook.value)] = [x,y];
          editing = false;
        } else zones[active].positions = zones[active].points.push([x,y]);
      } else {
        if (!corner) {
          if (zone && !editing) {
            if (zones.length>=60) return;
            active = zones.length;
          }
          corner = [x,y];
          render();
          return;
        }
        const [a,b] = corner;
        if (Math.abs(a-x)<15 || Math.abs(b-y)<15) {
          state.textContent = 'Zone trop petite · Coin opposé';
          return;
        }
        remember();
        zones[active] = {kind,name:zone?.name || '',positions:zone?.positions || 0,
          box:[Math.min(x,a),Math.min(y,b),Math.max(x,a),Math.max(y,b)]};
        corner = null;
        editing = false;
      }
      render();
    }
    function reorder(delta) {
      const to = active+delta;
      if (to<0 || to>=zones.length) return;
      remember();
      [zones[active],zones[to]] = [zones[to],zones[active]];
      select(to);
    }
    get('[data-up]').onclick = ()=>reorder(-1);
    get('[data-down]').onclick = ()=>reorder(1);
    picker.onchange = ()=>select(Number(picker.value));
    get('[data-new]').onclick = ()=>select(zones.length);
    for (const btn of kinds) btn.onclick = ()=>{
      if (kind===btn.dataset.kind || zones.length>=60) return;
      kind = btn.dataset.kind;
      select(zones.length);
    };
    get('[data-redraw]').onclick = ()=>{editing=true; corner=null; feedback();};
    movePin.onclick = ()=>{editing=!editing; feedback();};
    hook.onchange = ()=>{editing=true; feedback();};
    get('[data-remove-pin]').onclick = ()=>{
      const zone = zones[active];
      remember();
      zone.positions--;
      zone.points.splice(Number(hook.value),1);
      if (!zone.positions) zones.splice(active,1);
      select(Math.max(0,Math.min(active,zones.length-1)));
    };
    get('[data-drop]').onclick = ()=>{
      remember();
      zones.splice(active,1);
      select(Math.max(0,Math.min(active,zones.length-1)));
    };
    undo.onclick = ()=>{
      if (corner || editing) return select(active);
      if (!history.length) return;
      ({zones,active,kind} = JSON.parse(history.pop()));
      render();
    };
    name.onfocus = count.onfocus = remember;
    name.oninput = ()=>{
      zones[active].name = name.value.trim();
      picker.selectedOptions[0].textContent = label(zones[active],active);
      feedback();
    };
    count.oninput = ()=>{
      zones[active].positions = count.value==='' && !count.validity.badInput ? 0 :
        count.validity.valid ? Number(count.value) : -1;
      feedback();
    };
    return {reset,tap,incomplete,values:()=>JSON.parse(JSON.stringify(zones)),show(enabled) {
      tools.hidden = !enabled;
      config.hidden = true;
      if (enabled) render();
    }};
  }
  function positionText(n) { return n+' position'+(n===1?'':'s'); }
  window.SectionZones = {draw,editor,label,positionText};
})();
