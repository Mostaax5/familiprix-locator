import {VALUES, ALL, MAX_FLOAT, amount, quantity, money, label, splitDrawer,
        ROLLS, rollKeys, face, worth, unitLabel, sheetOrder} from './drawer.mjs';
import {setupPhoto} from './photo.mjs';
import {makeSheet} from './sheet.mjs';

const $ = id => document.getElementById(id);
const inputs = new Map();
const icon = name => '<svg class="icon" aria-hidden="true"><use href="/static/vendor/controls.svg#'+name+'"/></svg>';
const plan = $('plan');
const entries = $('counts');

function group(name, symbol, values) {
  const section = document.createElement('div');
  section.innerHTML = '<div class="count-row caption"><h2>'+icon(symbol)+' '+name+
    '</h2><span>Quantité</span><span>Montant</span></div>';
  for (const value of values) {
    const row = document.createElement('div');
    const text = unitLabel(value);
    const caption = value in ROLLS ?
      ROLLS[value]+' × '+label(face(value))+'<small>'+label(worth(value))+' / roul.</small>' : text;
    row.className = 'count-row';
    row.innerHTML = '<label for="qty-'+value+'">'+caption+'</label>'+
      '<div class="stepper"><button aria-label="Retirer un '+text+'" title="Retirer un '+text+'">'+icon('minus')+'</button>'+
      '<input inputmode="numeric" autocomplete="off" id="qty-'+value+'" placeholder="0" enterkeyhint="next">'+
      '<button aria-label="Ajouter un '+text+'" title="Ajouter un '+text+'">'+icon('plus')+'</button></div><output for="qty-'+value+'"></output>';
    const input = row.querySelector('input');
    if (value in ROLLS) input.setAttribute('aria-label','Nombre de rouleaux de '+label(face(value)));
    inputs.set(value, input);
    input.addEventListener('input', calculate);
    input.addEventListener('focus', () => input.select());
    input.addEventListener('keydown', event => {
      if (event.key !== 'Enter') return;
      event.preventDefault();
      const visible = [...inputs.values()].filter(i => !i.closest('[hidden]'));
      const next = visible[visible.indexOf(input)+1];
      if (next) next.focus();
      else { input.blur(); $('result').scrollIntoView({block:'start'}); }
    });
    row.querySelectorAll('button').forEach((button,i) => {
      button.onclick = () => {
        const n = quantity(input.value || '0');
        if (n === null) return input.focus();
        input.value = String(n + (i ? 1 : -1));
        calculate();
      };
    });
    section.append(row);
  }
  entries.append(section);
  return section;
}
const order=sheetOrder();
const jumpRolls=document.createElement('button');
jumpRolls.className='outline';
jumpRolls.type='button';
jumpRolls.onclick=()=>inputs.get(rollKeys[0]).focus();
entries.before(jumpRolls);
group('Pièces','coins',order.slice(0,5));
group('Billets','banknote',order.slice(5,10));
group('Rouleaux','coins',rollKeys).className='rolls';
const extra = group('Autres','coins',ALL.filter(v => !VALUES.includes(v)));
function rare(visible) {
  extra.hidden = !visible;
  $('rare').hidden = visible;
  $('rare').setAttribute('aria-expanded', String(visible));
}
rare(false);
$('rare').onclick = () => { rare(true); inputs.get(50).focus(); };

function reconcile() {
  const expected = amount($('expected').value);
  const invalid = !!$('expected').value && expected === null;
  $('expected').setAttribute('aria-invalid',String(invalid));
  const diff = expected !== null && entries.dataset.total ? Number(entries.dataset.total)-expected : null;
  $('balance').textContent = invalid ? 'Solde invalide' : diff === null ? '' :
    diff === 0 ? 'Solde conforme' : (diff < 0 ? 'Manque : ' : 'Surplus : ')+money(Math.abs(diff));
  $('balance').classList.toggle('warning',invalid || !!diff);
  $('print').disabled = plan.hidden || invalid;
}

function calculate() {
  const counts = {};
  let total = 0;
  let valid = true;
  for (const [v,input] of inputs) {
    const n = quantity(input.value || '0');
    const row = input.closest('.count-row');
    input.setAttribute('aria-invalid', String(n === null));
    const subtotal = worth(v)*n;
    row.querySelector('output').textContent = n === null ? 'Invalide' : money(subtotal);
    total += subtotal;
    row.querySelector('button').disabled = !n;
    row.querySelector('button:last-child').disabled = n === null || n >= 9999;
    row.classList.toggle('filled',n>0);
    counts[v] = n;
    if (n === null) valid = false;
  }
  const target = amount($('float').value);
  const goalValid = target !== null && target <= MAX_FLOAT;
  $('float').setAttribute('aria-invalid', String(!goalValid));
  const result = valid && goalValid ? splitDrawer(counts,target) : null;
  const empty = result && ![...inputs.values()].some(input => input.value);
  const exact = result?.state === 'exact';
  const short = !empty && result?.state === 'short';
  $('total').textContent = valid ? money(total) : '...';
  const rollTotal=rollKeys.reduce((sum,k)=>sum+worth(k)*counts[k],0);
  jumpRolls.textContent='Rouleaux · '+(rollKeys.some(k=>counts[k]===null)?'Quantité invalide':money(rollTotal))+' ↓';
  $('action').textContent = short ? 'À ajouter' : empty || exact ? 'À retirer' : 'Retrait';
  $('surplus').textContent = !result ? '...' : empty ? money(0) : exact || short ? money(Math.abs(result.difference)) : 'Change requis';
  $('remaining-label').textContent = exact ? 'À garder' : 'Fonds cible';
  $('remaining').textContent = goalValid ? money(target) : '...';
  $('difference').classList.toggle('warning',!empty && !exact);
  $('message').textContent = !valid ? 'Quantité : un nombre entier de 0 à 9 999.' :
    !goalValid ? 'Fonds : de 0 à 10 000 $, avec au plus deux décimales.' :
    empty ? 'Aucune quantité saisie.' :
    short ? 'Aucun retrait. Il manque '+money(-result.difference)+' pour atteindre le fonds.' :
    !exact ? 'Impossible de garder exactement '+money(target)+' avec ces coupures. Échangez de la monnaie, puis recomptez. Excédent : '+money(result.difference)+'.' :
    !result.difference ? 'Fonds exact. Aucun retrait.' : 'Grosses coupures en priorité.';
  $('message').classList.toggle('warning',!exact && !empty);
  $('progress').textContent = '';
  plan.hidden = !result?.rows.length;
  document.querySelector('.jump').hidden = plan.hidden;
  entries.dataset.total = result && !empty ? String(result.total) : '';
  reconcile();
  if (plan.querySelector('input:checked')) {
    $('feedback').textContent = 'Décompte modifié. Retraits décochés : vérifiez les montants déjà retirés.';
  }
  plan.tBodies[0].replaceChildren();
  plan.tFoot.replaceChildren();
  if (plan.hidden) return;
  const progress = () => {
    let remaining = result.difference;
    for (const box of plan.querySelectorAll('input:checked')) remaining -= Number(box.value);
    $('progress').textContent = remaining ? 'Reste à retirer : '+money(remaining) : 'Retrait vérifié · Fonds : '+money(target);
  };
  const positions=[...inputs.keys()];
  result.rows.sort((a,b)=>positions.indexOf(a.key)-positions.indexOf(b.key));
  for (const {key, value, remove, keep, count} of result.rows) {
    const row = plan.tBodies[0].insertRow();
    row.insertCell().textContent = unitLabel(key);
    const out = row.insertCell();
    if (remove) {
      out.innerHTML = '<label><input type="checkbox" value="'+remove*value+'" aria-label="'+remove+' × '+unitLabel(key)+' retirés">'+
        '<span>'+remove+'<small>'+money(remove*value)+'</small></span></label>';
      out.querySelector('input').onchange = progress;
    } else out.textContent = exact ? '0' : '—';
    row.insertCell().textContent = exact ? keep : short ? count : '—';
  }
  const foot = plan.tFoot.insertRow();
  foot.insertCell().textContent = 'Total';
  foot.insertCell().textContent = exact ? money(result.difference) : '—';
  foot.insertCell().textContent = exact ? money(result.target) : short ? money(result.total) : '—';
  if (exact && result.difference) progress();
}
$('float').oninput = calculate;
$('expected').oninput = reconcile;
$('reset').onclick = () => {
  if (!confirm('Effacer les quantités et le solde attendu ? Le fonds de caisse sera conservé.')) return;
  for (const input of inputs.values()) input.value = '';
  $('expected').value = '';
  rare(false);
  calculate();
  $('feedback').textContent = '';
};
$('print').onclick = () => window.print();
$('sheet').onclick = () => {
  if (!$('paper-content').childElementCount) $('paper-content').append(makeSheet());
  $('paper').showModal();
};
$('print-sheet').onclick = () => window.print();
document.querySelectorAll('[data-close]').forEach(button => button.onclick = () => button.closest('dialog').close());
setupPhoto(counts => {
  const replaceRolls=rollKeys.some(key=>key in counts);
  const affected=[...inputs].filter(([key])=>replaceRolls || !(key in ROLLS));
  if (affected.some(([,i])=>i.value && i.value!=='0') && !confirm('Remplacer le décompte actuel par les quantités vérifiées ?')) return false;
  for (const [v,input] of affected) input.value = counts[v] === undefined ? '' : String(counts[v]);
  rare(50 in counts || 1 in counts);
  calculate();
  return true;
});
calculate();
