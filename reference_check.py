#!/usr/bin/env python3
"""Verification independante (Python pur, sans Spark) des donnees et des resultats attendus des Parties 2 et 3.
Sert de reference pour valider les sorties Spark :  python reference_check.py  ->  results/reference_values.json
"""
import json
from collections import Counter, defaultdict
from datetime import datetime

ev = [json.loads(l) for l in open("data/urgences_history.jsonl", encoding="utf-8")]
fac = {f["facility_id"]: f for f in map(json.loads, open("data/facilities.json", encoding="utf-8"))}
P = lambda s: datetime.strptime(s, "%Y-%m-%dT%H:%M:%SZ")

out = {"n_events": len(ev), "n_facilities": len(fac)}
out["n_visits"] = len({e["visit_id"] for e in ev})
out["status_counts"] = dict(Counter(e["status"] for e in ev))

# doublons (meme visit_id + status)
key = Counter((e["visit_id"], e["status"]) for e in ev)
dups = sum(v - 1 for v in key.values())
out["duplicates"] = dups
out["duplicate_rate_pct"] = round(100 * dups / len(ev), 2)
out["n_after_dedup"] = len(key)

# Part 2 (sur donnees brutes, comme le RDD : doublons inclus)
care = [e for e in ev if e["status"] == "CARE_STARTED"]
cnt, tot = Counter(), defaultdict(int)
for e in care:
    cnt[e["city"]] += 1
    tot[e["city"]] += e["wait_minutes"]
out["care_by_city"] = dict(sorted(cnt.items()))
out["avg_wait_by_city"] = {c: round(tot[c] / cnt[c], 2) for c in sorted(cnt)}
out["triaged_by_priority"] = dict(sorted(Counter(e["priority"] for e in ev if e["status"] == "TRIAGED").items()))
fcnt = Counter(e["facility_id"] for e in care)
out["top5_facilities"] = fcnt.most_common(5)

# Part 3 : par type x ville (brut)
tc, tt = Counter(), defaultdict(int)
for e in care:
    k = (fac[e["facility_id"]]["type"], e["city"])
    tc[k] += 1
    tt[k] += e["wait_minutes"]
out["by_type_city"] = [{"city": c, "type": t, "prises_en_charge": tc[(t, c)], "delai_moyen": round(tt[(t, c)] / tc[(t, c)], 2)}
                       for (t, c) in sorted(tc, key=lambda k: (k[1], k[0]))]
# wait_band
band = Counter("court" if e["wait_minutes"] < 15 else "moyen" if e["wait_minutes"] <= 45 else "long" for e in care)
out["wait_band_counts_raw"] = dict(band)

# auto-jointure ARRIVED x CARE_STARTED (apres dedoublonnage)
seen, arr, cs = set(), {}, {}
for e in ev:
    k = (e["visit_id"], e["status"])
    if k in seen:
        continue
    seen.add(k)
    if e["status"] == "ARRIVED":
        arr[e["visit_id"]] = P(e["event_time"])
    elif e["status"] == "CARE_STARTED":
        cs[e["visit_id"]] = (P(e["event_time"]), e["wait_minutes"])
pairs = [(v, cs[v]) for v in cs if v in arr]
bad = [v for v, (t, w) in pairs if abs((t - arr[v]).total_seconds() / 60 - w) > 1.0]
out["selfjoin_pairs"] = len(pairs)
out["selfjoin_incoherent"] = len(bad)
out["care_without_arrived"] = len(cs) - len(pairs)

# controles de coherence utiles pour la Partie 6 (jalon 2)
tr = [e for e in ev if e["status"] == "TRANSFERRED"]
out["transfers"] = len(tr)
out["transfer_to_unknown"] = sum(1 for e in tr if e["transfer_to"] not in fac)
out["transfer_to_self"] = sum(1 for e in tr if e["transfer_to"] == e["facility_id"])
out["cross_group_not_chu"] = sum(1 for e in tr if fac[e["transfer_to"]]["hospital_group"] != fac[e["facility_id"]]["hospital_group"]
                                 and fac[e["transfer_to"]]["type"] != "CHU")
# retards : evenement dont event_time est anterieur a l'evenement precedent du fichier de plus de 60 s
late, last = 0, None
mx = None
for e in ev:
    t = P(e["event_time"])
    if mx is not None and (mx - t).total_seconds() > 60:
        late += 1
    mx = t if mx is None or t > mx else mx
out["late_events_in_file_order"] = late
out["late_rate_pct"] = round(100 * late / len(ev), 2)

json.dump(out, open("results/reference_values.json", "w", encoding="utf-8"), ensure_ascii=False, indent=2)
print(json.dumps({k: v for k, v in out.items() if k not in ("by_type_city",)}, ensure_ascii=False, indent=1))
