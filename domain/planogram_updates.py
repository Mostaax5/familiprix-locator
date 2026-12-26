"""Match existing shelf runs only. Never infer a destination from a file name."""
from collections import defaultdict
import hashlib
import json
import re

from domain.layout import normalize_layout_config
from domain.section_setup import placement_identity as identity


def signature(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, default=str).encode()).hexdigest()


def version(value):
    if re.fullmatch(r"[0-9]{1,12}", str(value)):
        return int(value)
    return None


def differences(old, incoming):
    # Pair identical slots first so duplicate facings never displace a stable record.
    keep = {}
    changes = []
    available = defaultdict(list)
    pending = []
    for slot, item in old.items():
        code = identity(item)
        if code and slot in incoming and identity(incoming[slot]) == code:
            keep[slot] = item["id"]
        elif code:
            available[code].append((slot, item))
    for slot, item in incoming.items():
        if slot in keep:
            continue
        options = available[identity(item)]
        if options:
            source, previous = options.pop()
            keep[slot] = previous["id"]
            changes.append(["move", previous["name"], previous["barcode"], source, slot])
        else:
            pending.append(["add", item["name"], item["barcode"], None, slot])
    retained = set(keep.values())
    removed = [p for p in old.values() if p["id"] not in retained]
    for p in removed:
        changes.append(["remove", p["name"], p["barcode"], (p["section"],p["shelf"],p["position"]), None])
    return keep, changes + pending, removed


def suggest(db, products, meta, digest, fixture_for_side):
    def stop(message):
        return {"message": message}

    if not products or len(products) > 5000:
        return stop("PDF vide ou trop volumineux pour la mise à jour.")
    number = str(meta.get("number") or "")
    history = {}
    partial = None
    if number:
        records = db.execute("""SELECT aisle,side,section,plano_version,tablette_start,tablette_end
                                FROM planogram_imports WHERE plano_number=? ORDER BY id DESC""", (number,))
        ranges = set()
        for h in records:
            address = (h["aisle"],h["side"],str(h["section"]))
            history.setdefault(address,h["plano_version"])
            if meta.get("version") and h["plano_version"] == str(meta["version"]):
                ranges.add((h["tablette_start"], h["tablette_end"]))
        # History can limit the PDF extent but must never choose its physical location.
        if len(ranges) == 1:
            first, last = ranges.pop()
            if str(first).isdigit() and str(last).isdigit():
                first, last = int(first), int(last)
                tabs = {int(p["tablette"]) for p in products}
                if first <= last and first in tabs and last in tabs and (min(tabs),max(tabs)) != (first,last):
                    partial = dict(first=first,last=last,start=min(tabs),end=max(tabs))
                    products = [p for p in products if first <= int(p["tablette"]) <= last]
    shelves = defaultdict(dict)
    codes = set()
    for p in products:
        tab, pos = int(p["tablette"]), int(p["position"])
        if pos in shelves[tab] or not identity(p):
            return stop("Position en double ou UPC incomplet. Vérifiez le PDF en import manuel.")
        shelves[tab][pos] = p
        codes.add(identity(p))
    tabs = sorted(shelves)
    if len(codes) < 2 or tabs[-1]-tabs[0]+1 != len(tabs):
        return stop("Il faut au moins deux UPC distincts et des tablettes consécutives.")
    by_code = defaultdict(set)
    for i, tab in enumerate(tabs):
        for p in shelves[tab].values():
            by_code[identity(p)].add(i)

    groups = defaultdict(dict)
    rows = db.execute("""SELECT id,aisle,side,section,shelf,position,barcode,name,modified_at,
                         product_code,is_plano FROM products ORDER BY id""")
    for record in rows:
        p = dict(record)
        if not all(str(p[k]).isdigit() for k in ("section","shelf","position")):
            continue
        groups[p["aisle"],p["side"]][int(p["section"]),int(p["shelf"]),int(p["position"])] = p

    layouts = {r["aisle"]: dict(r) for r in db.execute("SELECT * FROM aisle_layouts WHERE enabled=1")}
    candidates = {}
    work = 0
    for (aisle, side), slots in groups.items():
        layout = layouts.get(aisle)
        if not layout:
            continue
        matches = [(s,t,key) for (s,t,_),p in slots.items() if (key := identity(p)) in codes]
        if not matches:
            continue
        cfg = normalize_layout_config(layout["config_json"],layout["max_section"],
                                      layout["max_shelf"],layout["max_position"])
        sections = cfg["sides"].get(side,{}).get("sections",[])
        if not sections:
            sections = [fixture_for_side(cfg,side) or {}]
        # Each matching UPC votes for an offset along the same route as the importer.
        for direction in ("ascending","descending"):
            if len(sections)==1 and direction=="descending":
                continue
            order = list(enumerate(sections,1))
            if direction=="descending":
                order.reverse()
            route = [(s,t) for s,sec in order for t in range(1,len(sec.get("shelves",[]))+1)]
            offsets = {key:i for i,key in enumerate(route)}
            votes = defaultdict(set)
            for s,t,code in matches:
                if (s,t) not in offsets:
                    continue
                work += len(by_code[code])
                if work > 250000:
                    return stop("Trop de répétitions. Vérifiez les emplacements en import manuel.")
                for i in by_code[code]:
                    start = offsets[s,t]-i
                    if 0 <= start <= len(route)-len(tabs):
                        votes[start].add(code)
            for start, hits in votes.items():
                if len(hits)<2 or len(hits)*2<len(codes):
                    continue
                work += len(tabs)
                if work > 250000:
                    return stop("Trop de destinations possibles. Utilisez l’import manuel.")
                path = tuple(route[start:start+len(tabs)])
                candidates.setdefault((aisle,side,path),(len(hits),direction))
    if not candidates:
        return stop("Aucun emplacement fiable parmi les "+str(len(groups))+
                    " côtés et façades occupés du plan actuel. Aucun changement. Vérifiez le plan ou utilisez l’import manuel.")
    ranked = sorted(candidates.items(), key=lambda c:c[1][0], reverse=True)
    (aisle,side,path),(hits,direction) = ranked[0]
    if len(ranked)>1 and hits-ranked[1][1][0] < max(1,len(codes)*.15):
        return stop("Plusieurs emplacements possibles. Choisissez la destination en import manuel.")
    section, shelf = path[0]
    previous = history.get((aisle,side,str(section)))
    target = set(path)
    old = {k:p for k,p in groups[aisle,side].items() if k[:2] in target}
    incoming = {(*loc,pos):p for loc,tab in zip(path,tabs) for pos,p in shelves[tab].items()}
    keep, changes, removed = differences(old,incoming)
    issues = []
    if history and previous is None:
        issues.append("L’historique de ce numéro indique une autre section.")
    before, after = version(previous), version(meta.get("version"))
    if before is not None and after is not None and after < before:
        issues.append("Version antérieure à celle déjà importée.")
    if hits < .65*len(codes) or len(keep) < .6*max(len(old), len(incoming)):
        issues.append("Trop de différences avec le plan actuel.")
    local = defaultdict(set)
    for k,p in old.items():
        local[k[:2]].add(identity(p))
    for loc,tab in zip(path,tabs):
        if not any(identity(p) in local[loc] for p in shelves[tab].values()):
            issues.append("Une tablette entière est sans correspondance.")
            break
    if any(not p["is_plano"] or not identity(p) for p in old.values()):
        issues.append("Produit hors planogramme ou sans UPC à protéger.")
    if any(identity(p).startswith("store:") for p in removed) or any(
            identity(p).startswith("store:") and k not in keep for k,p in incoming.items()):
        issues.append("Code à 11 chiffres sans correspondance exacte du code Familiprix.")
    by_id = {p["id"]:p for p in old.values()}
    for key, pid in keep.items():
        code = incoming[key].get("code_familiprix")
        if code and by_id[pid]["product_code"] and code != by_id[pid]["product_code"]:
            issues.append("Conflit de code Familiprix pour un même UPC.")
            break
    if not changes and not issues:
        issues.append("Emplacements déjà identiques.")
    result = dict(aisle=aisle,side=side,path=path,direction=direction,hits=hits,total=len(codes),
                  previous=previous,changes=changes,message=" ".join(issues))
    if partial:
        result["partial"] = partial
    if not issues:
        result["preview"] = signature([digest,meta,result,list(old.values())])
    return result
