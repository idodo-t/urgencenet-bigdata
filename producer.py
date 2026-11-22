#!/usr/bin/env python3
"""
producer.py - generateur de donnees synthetiques UrgenceNet.ma

Modes :
  python producer.py --mode facilities                  -> data/facilities.json (40 etablissements, JSON Lines)
  python producer.py --mode file  --n 50000             -> data/urgences_history.jsonl (~50 000 evenements)
  python producer.py --mode kafka --rate 20             -> publie ~20 evt/s dans le topic Kafka "urgences"

Le generateur simule volontairement :
  * ~5 % d'evenements en retard (jusqu'a 15 min, tablette de triage hors reseau)
  * ~2 % de doublons (meme visit_id et meme status)
Cycle de vie d'un passage : ARRIVED -> TRIAGED -> CARE_STARTED -> DISCHARGED | TRANSFERRED
Regle des transferts : entre groupes hospitaliers, uniquement vers un CHU.
Les donnees sont entierement synthetiques (patients pseudonymises P-xxxxx).
"""
import argparse
import json
import os
import random
import sys
import time
from datetime import datetime, timedelta, timezone

# ----------------------------------------------------------------------------- referentiel
CITIES = {
    # ville : (groupe hospitalier, code desk, latitude, longitude)
    "Casablanca": ("GHT-Atlantique", "CAS", 33.5731, -7.5898),
    "Rabat":      ("GHT-Nord",       "RAB", 34.0209, -6.8416),
    "Tanger":     ("GHT-Nord",       "TAN", 35.7595, -5.8340),
    "Marrakech":  ("GHT-Sud",        "MAR", 31.6295, -7.9811),
}
# 10 etablissements par ville : 1 CHU, 2 hopitaux regionaux, 3 cliniques, 4 centres de sante
TYPES_PER_CITY = (["CHU"] + ["HOPITAL_REGIONAL"] * 2 + ["CLINIQUE"] * 3 + ["CENTRE_SANTE"] * 4)
BEDS = {"CHU": (400, 900), "HOPITAL_REGIONAL": (150, 350), "CLINIQUE": (40, 120), "CENTRE_SANTE": (10, 40)}
DEPARTMENTS = ["Traumatologie", "Cardiologie", "Pediatrie", "Medecine generale", "Neurologie", "Gynecologie"]
# delai d'attente moyen (minutes) selon la priorite 1 (urgent) .. 5 (non urgent)
WAIT_MEAN = {1: 5, 2: 14, 3: 28, 4: 45, 5: 70}
PRIORITY_WEIGHTS = [0.07, 0.18, 0.35, 0.25, 0.15]

LATE_RATE = 0.05
DUP_RATE = 0.02
MAX_LATE_MIN = 15


def build_facilities(rng):
    facs, i = [], 1
    for city, (group, code, lat, lon) in CITIES.items():
        for t in TYPES_PER_CITY:
            lo, hi = BEDS[t]
            facs.append({
                "facility_id": f"F-{i:03d}",
                "name": f"{t.replace('_', ' ').title()} {city} {i:02d}",
                "city": city,
                "hospital_group": group,
                "type": t,
                "beds": rng.randint(lo, hi),
                "latitude": round(lat + rng.uniform(-0.06, 0.06), 5),
                "longitude": round(lon + rng.uniform(-0.06, 0.06), 5),
            })
            i += 1
    return facs


def fmt(dt):
    return dt.strftime("%Y-%m-%dT%H:%M:%SZ")


class Generator:
    def __init__(self, seed=42):
        self.rng = random.Random(seed)
        self.facs = build_facilities(self.rng)
        self.by_id = {f["facility_id"]: f for f in self.facs}
        self.chus = [f for f in self.facs if f["type"] == "CHU"]
        self.weights = [f["beds"] for f in self.facs]
        self.visit_seq = 0
        self.patients = [f"P-{n:05d}" for n in range(1, 8001)]

    def pick_destination(self, src):
        """Transfert intra-groupe (n'importe quel etablissement), ou inter-groupes vers un CHU."""
        rng = self.rng
        same_group = [f for f in self.facs
                      if f["hospital_group"] == src["hospital_group"] and f["facility_id"] != src["facility_id"]]
        if rng.random() < 0.85:
            # intra-groupe : on privilegie les CHU et hopitaux regionaux
            w = [3 if f["type"] == "CHU" else 2 if f["type"] == "HOPITAL_REGIONAL" else 1 for f in same_group]
            return rng.choices(same_group, weights=w)[0]
        others = [c for c in self.chus if c["hospital_group"] != src["hospital_group"]]
        return rng.choice(others)

    def new_visit(self, arrival):
        """Retourne la liste des evenements (dict) d'un passage, avec event_time exact."""
        rng = self.rng
        self.visit_seq += 1
        fac = rng.choices(self.facs, weights=self.weights)[0]
        visit_id = f"V-{self.visit_seq:07d}"
        patient = rng.choice(self.patients)
        dept = rng.choice(DEPARTMENTS)
        prio = rng.choices([1, 2, 3, 4, 5], weights=PRIORITY_WEIGHTS)[0]
        triage_after = rng.randint(2, 10)                       # minutes apres l'arrivee
        wait = max(triage_after + 1, int(rng.expovariate(1 / WAIT_MEAN[prio])) + 2)
        wait = min(wait, 240)
        desk = f"T-{CITIES[fac['city']][1]}-{rng.randint(1, 6):02d}"

        base = {"visit_id": visit_id, "patient_id": patient, "facility_id": fac["facility_id"], "city": fac["city"]}

        def ev(status, t, **kw):
            e = dict(base)
            e.update({"status": status, "priority": None, "wait_minutes": None, "department": dept,
                      "desk_id": None, "transfer_to": None, "event_time": fmt(t)})
            e.update(kw)
            return e

        t_arr = arrival
        t_tri = t_arr + timedelta(minutes=triage_after, seconds=rng.randint(0, 59))
        t_care = t_arr + timedelta(minutes=wait)                # exactement wait minutes apres l'arrivee
        events = [
            ev("ARRIVED", t_arr),
            ev("TRIAGED", t_tri, priority=prio, desk_id=desk),
            ev("CARE_STARTED", t_care, priority=prio, wait_minutes=wait),
        ]
        t_end = t_care + timedelta(minutes=rng.randint(15, 180), seconds=rng.randint(0, 59))
        # les cas tres urgents sont plus souvent transferes
        p_transfer = 0.30 if prio == 1 else 0.20 if prio == 2 else 0.10
        if rng.random() < p_transfer:
            dest = self.pick_destination(fac)
            events.append(ev("TRANSFERRED", t_end, priority=prio, transfer_to=dest["facility_id"]))
        else:
            events.append(ev("DISCHARGED", t_end, priority=prio))
        return events

    def apply_noise(self, events):
        """Ajoute retards et doublons. Retourne [(ingest_time, event)] ; event_time reste inchange."""
        rng = self.rng
        out = []
        for e in events:
            t = datetime.strptime(e["event_time"], "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)
            delay = timedelta(minutes=rng.uniform(1, MAX_LATE_MIN)) if rng.random() < LATE_RATE else timedelta(0)
            out.append((t + delay, e))
            if rng.random() < DUP_RATE:
                out.append((t + delay + timedelta(seconds=rng.randint(0, 5)), dict(e)))
        return out


def mode_facilities(args):
    g = Generator(args.seed)
    os.makedirs(os.path.dirname(args.facilities) or ".", exist_ok=True)
    with open(args.facilities, "w", encoding="utf-8") as f:
        for fac in g.facs:
            f.write(json.dumps(fac, ensure_ascii=False) + "\n")
    print(f"{len(g.facs)} etablissements ecrits dans {args.facilities}")


def mode_file(args):
    g = Generator(args.seed)
    start = datetime(2026, 11, 1, 0, 0, 0, tzinfo=timezone.utc)
    horizon_s = 14 * 24 * 3600                                   # 14 jours d'historique
    pending, n_visits = [], 0
    target = int(args.n * 1.0)
    while len(pending) < target * 1.03:                          # petit surplus (doublons) avant coupe
        arrival = start + timedelta(seconds=g.rng.randint(0, horizon_s))
        pending.extend(g.apply_noise(g.new_visit(arrival)))
        n_visits += 1
    pending.sort(key=lambda x: x[0])                             # ordre d'ARRIVEE dans le fichier (les retards sont decales)
    pending = pending[:args.n]
    os.makedirs(os.path.dirname(args.history) or ".", exist_ok=True)
    with open(args.history, "w", encoding="utf-8") as f:
        for _, e in pending:
            f.write(json.dumps(e, ensure_ascii=False) + "\n")
    print(f"{len(pending)} evenements ecrits dans {args.history} (~{n_visits} passages)")
    # referentiel a cote de l'historique s'il n'existe pas deja
    if not os.path.exists(args.facilities):
        mode_facilities(args)


def mode_kafka(args):
    try:
        from kafka import KafkaProducer
    except ImportError:
        sys.exit("Installez kafka-python :  pip install kafka-python")
    g = Generator(args.seed)
    prod = KafkaProducer(bootstrap_servers=args.bootstrap,
                         key_serializer=lambda k: k.encode(),
                         value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode())
    print(f"Publication dans '{args.topic}' sur {args.bootstrap} a ~{args.rate} evt/s (Ctrl+C pour arreter)")
    # file d'evenements planifies : (heure d'emission reelle, evenement)
    queue, sent, interval = [], 0, 1.0 / args.rate
    next_visit_at = time.time()
    try:
        while True:
            now = time.time()
            # on cree de nouveaux passages au rythme voulu (4 evenements ~ 1 passage)
            while next_visit_at <= now:
                arrival = datetime.now(timezone.utc)
                # on compresse le cycle de vie : etapes espacees de quelques secondes a quelques dizaines de secondes
                evs = g.new_visit(arrival)
                step = 0.0
                for e in evs:
                    step += g.rng.uniform(1, 8)
                    et = arrival + timedelta(seconds=step)
                    e["event_time"] = fmt(et)
                for ingest, e in g.apply_noise(evs):
                    queue.append((time.time() + (ingest - datetime.strptime(evs[0]["event_time"], "%Y-%m-%dT%H:%M:%SZ")
                                                 .replace(tzinfo=timezone.utc)).total_seconds(), e))
                next_visit_at += interval * 4
            due = [x for x in queue if x[0] <= now]
            queue = [x for x in queue if x[0] > now]
            for _, e in sorted(due, key=lambda x: x[0]):
                prod.send(args.topic, key=e["visit_id"], value=e)
                sent += 1
            if sent and sent % 200 < len(due):
                print(f"  {sent} evenements envoyes")
            time.sleep(0.05)
    except KeyboardInterrupt:
        prod.flush()
        print(f"Arret. {sent} evenements envoyes.")


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--mode", choices=["facilities", "file", "kafka"], required=True)
    p.add_argument("--n", type=int, default=50000, help="nombre d'evenements (mode file)")
    p.add_argument("--rate", type=float, default=20, help="evenements par seconde (mode kafka)")
    p.add_argument("--seed", type=int, default=42)
    p.add_argument("--history", default="data/urgences_history.jsonl")
    p.add_argument("--facilities", default="data/facilities.json")
    p.add_argument("--topic", default="urgences")
    p.add_argument("--bootstrap", default="localhost:29092")
    args = p.parse_args()
    {"facilities": mode_facilities, "file": mode_file, "kafka": mode_kafka}[args.mode](args)


if __name__ == "__main__":
    main()
