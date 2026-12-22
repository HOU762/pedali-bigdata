#!/usr/bin/env python3
"""
producer.py — Générateur d'événements de trajets Pedali.ma (données synthétiques).

Deux modes :
  --mode file   écrit un historique JSON Lines (Partie 2/3)
                  python producer.py --mode file --n 50000
  --mode kafka  publie en continu dans le topic Kafka `trips` (Parties 4/5)
                  python producer.py --mode kafka --rate 20

Cycle de vie d'un trajet :
  RESERVED -> CANCELLED
  RESERVED -> UNLOCKED -> FAULT_REPORTED
  RESERVED -> UNLOCKED -> ENDED

Cas réels simulés volontairement :
  * ~5 % d'événements en retard (émis jusqu'à 15 min après leur event_time) ;
  * ~2 % de doublons (même trip_id et même status, JSON identique) ;
  * flux pendulaires : résidentiel -> centre d'affaires/gare/université le matin,
    sens inverse le soir ;
  * une station qui se vide sans jamais être réapprovisionnée (DRAIN_STATION) ;
  * une boucle touristique A -> B -> C -> A à Marrakech (LOOP_STATIONS) ;
  * un véhicule qui accumule les signalements de panne (FAULTY_VEHICLE).

Toutes les heures sont en UTC. Périodes utilisées : matin [06h,10h[, soir [16h,20h[,
journee sinon.
"""
import argparse
import heapq
import json
import math
import random
import sys
import time
from collections import Counter
from datetime import datetime, timedelta, timezone
from pathlib import Path

# --------------------------------------------------------------------------- #
# Paramètres des scénarios injectés (documentés dans le README)
# --------------------------------------------------------------------------- #
DRAIN_STATION = "S-CAS-110"                                # Bourgogne 01 (Casablanca)
LOOP_STATIONS = ["S-RAK-005", "S-RAK-012", "S-RAK-018"]    # Jemaa el-Fna -> Majorelle -> Menara
FAULTY_VEHICLE_RANK = 42                                   # 42e trottinette de Casablanca -> V-SC-0042

VEHICLE_TYPES = ["BIKE", "EBIKE", "SCOOTER"]
VEHICLE_SHARE = [0.40, 0.35, 0.25]
VEHICLE_PREFIX = {"BIKE": "BK", "EBIKE": "EB", "SCOOTER": "SC"}
SPEED_KMH = {"BIKE": 11.0, "EBIKE": 17.0, "SCOOTER": 15.0}
# tarif = frais de déverrouillage + prix à la minute (MAD)
PRICING = {"BIKE": (3.0, 0.30), "EBIKE": (5.0, 0.65), "SCOOTER": (5.0, 0.90)}
BATTERY_DRAIN_PER_KM = {"EBIKE": 2.0, "SCOOTER": 3.5}

P_CANCEL = 0.08
P_FAULT = 0.03
P_FAULT_FAULTY_VEHICLE = 0.70
P_FAULTY_VEHICLE_PICK = 0.03       # part des trajets trottinette à Casablanca sur le véhicule défaillant
P_DRAIN_START = 0.025              # part des départs à Casablanca forcés depuis la station qui se vide
P_PENDULAR = 0.60                  # part des trajets pendulaires aux heures de pointe
P_SELF_LOOP = 0.03                 # trajets de loisir départ = arrivée
P_TOURIST_LOOP = 0.10              # part des trajets à Marrakech (8h-20h) remplacés par une boucle touristique
P_LATE = 0.05
MAX_LATE_S = 15 * 60
P_DUPLICATE = 0.02

# Profil horaire (UTC) des départs, utilisé en mode file
HOUR_PROFILE = [0.15, 0.10, 0.08, 0.08, 0.10, 0.25, 0.60, 1.40, 1.80, 1.20, 0.80, 0.85,
                1.00, 1.00, 0.85, 0.90, 1.20, 1.70, 1.80, 1.30, 0.90, 0.70, 0.45, 0.25]
EVENTS_PER_TRIP = 2.95             # moyenne approximative (sert à convertir --rate en trajets/s)

ORIGIN_ZONES_MORNING = {"residentiel"}
DEST_ZONES_MORNING = {"centre_affaires", "gare", "universite"}


def period_of(hour):
    if 6 <= hour < 10:
        return "matin"
    if 16 <= hour < 20:
        return "soir"
    return "journee"


def haversine_km(a, b):
    lat1, lon1, lat2, lon2 = map(math.radians, (a["latitude"], a["longitude"], b["latitude"], b["longitude"]))
    h = math.sin((lat2 - lat1) / 2) ** 2 + math.cos(lat1) * math.cos(lat2) * math.sin((lon2 - lon1) / 2) ** 2
    return 2 * 6371.0 * math.asin(math.sqrt(h))


def iso(ts):
    return datetime.fromtimestamp(ts, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def parse_iso(s):
    return datetime.strptime(s, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc).timestamp()


class Network:
    """Stations, flotte et usagers, construits de façon déterministe."""

    def __init__(self, stations, rng):
        self.rng = rng
        self.stations = {s["station_id"]: s for s in stations}
        self.cities = sorted({s["city"] for s in stations}, key=lambda c: -sum(1 for s in stations if s["city"] == c))
        self.by_city = {c: [s for s in stations if s["city"] == c] for c in self.cities}
        self.city_weights = [len(self.by_city[c]) for c in self.cities]

        missing = [sid for sid in [DRAIN_STATION] + LOOP_STATIONS if sid not in self.stations]
        if missing:
            raise SystemExit(f"Stations de scénario absentes du référentiel : {missing}")

        # Flotte : 4 véhicules par station, numérotation globale par type
        counters = Counter()
        self.fleet = {}
        for c in self.cities:
            n = len(self.by_city[c]) * 4
            self.fleet[c] = {}
            for vt, share in zip(VEHICLE_TYPES, VEHICLE_SHARE):
                ids = []
                for _ in range(int(n * share)):
                    counters[vt] += 1
                    ids.append(f"V-{VEHICLE_PREFIX[vt]}-{counters[vt]:04d}")
                self.fleet[c][vt] = ids
        self.faulty_vehicle = self.fleet["Casablanca"]["SCOOTER"][FAULTY_VEHICLE_RANK - 1]

        # Usagers : 50 par station, numérotation globale
        uid = 0
        self.users = {}
        for c in self.cities:
            self.users[c] = []
            for _ in range(len(self.by_city[c]) * 50):
                uid += 1
                self.users[c].append(f"U-{uid:05d}")

        # Batterie courante des véhicules électriques
        self.battery = {}

    # ---- choix des stations ------------------------------------------------ #
    def pick_start(self, city, hour):
        stations = self.by_city[city]
        if city == "Casablanca" and self.rng.random() < P_DRAIN_START:
            return self.stations[DRAIN_STATION], "drain"
        per = period_of(hour)
        if per in ("matin", "soir") and self.rng.random() < P_PENDULAR:
            zones = ORIGIN_ZONES_MORNING if per == "matin" else DEST_ZONES_MORNING
            cand = [s for s in stations if s["zone_type"] in zones]
            return self.rng.choice(cand), "pendular"
        weights = [s["capacity"] for s in stations]
        return self.rng.choices(stations, weights=weights)[0], "random"

    def pick_end(self, start, hour, kind):
        city = start["city"]
        stations = [s for s in self.by_city[city] if s["station_id"] != DRAIN_STATION]
        if kind == "pendular":
            per = period_of(hour)
            zones = DEST_ZONES_MORNING if per == "matin" else ORIGIN_ZONES_MORNING
            cand = [s for s in stations if s["zone_type"] in zones and s["station_id"] != start["station_id"]]
            weights = [1.0 / (0.5 + haversine_km(start, s)) for s in cand]
            return self.rng.choices(cand, weights=weights)[0]
        if self.rng.random() < P_SELF_LOOP and start["station_id"] != DRAIN_STATION:
            return start
        cand = [s for s in stations if s["station_id"] != start["station_id"]]
        # décroissance avec la distance : on privilégie les trajets de 1 à 4 km
        weights = [math.exp(-haversine_km(start, s) / 2.5) * s["capacity"] for s in cand]
        return self.rng.choices(cand, weights=weights)[0]

    # ---- véhicules ----------------------------------------------------------- #
    def pick_vehicle(self, city, vtype=None):
        if vtype is None:
            vtype = self.rng.choices(VEHICLE_TYPES, weights=VEHICLE_SHARE)[0]
        if city == "Casablanca" and vtype == "SCOOTER" and self.rng.random() < P_FAULTY_VEHICLE_PICK:
            vid = self.faulty_vehicle
        else:
            vid = self.rng.choice(self.fleet[city][vtype])
        return vid, vtype

    def current_battery(self, vid, vtype):
        if vtype == "BIKE":
            return None
        if vid not in self.battery or self.battery[vid] < 15:
            self.battery[vid] = self.rng.randint(45, 100)   # recharge / remplacement de batterie
        return self.battery[vid]


class TripFactory:
    def __init__(self, net, rng, run_id=""):
        self.net = net
        self.rng = rng
        self.trip_seq = 0
        # Préfixe propre à chaque lancement (mode kafka) : sans lui, un redémarrage repartirait
        # de T-00000001 et dropDuplicates(trip_id, status) supprimerait de vrais trajets.
        self.id_prefix = f"T-{run_id}-" if run_id else "T-"
        self.stats = Counter()

    def _new_trip_id(self):
        self.trip_seq += 1
        return f"{self.id_prefix}{self.trip_seq:08d}"

    def _base(self, trip_id, user, vid, vtype, start, city):
        return {
            "trip_id": trip_id, "user_id": user, "vehicle_id": vid, "vehicle_type": vtype,
            "start_station": start["station_id"], "end_station": None, "city": city,
            "status": None, "duration_s": None, "distance_km": None, "battery_pct": None,
            "price_mad": None, "event_time": None,
        }

    def _ride(self, start, end, vtype):
        """Retourne (duration_s, distance_km) réalistes."""
        if start["station_id"] == end["station_id"]:
            duration = self.rng.uniform(8, 45) * 60
            distance = SPEED_KMH[vtype] * duration / 3600 * self.rng.uniform(0.4, 0.7)
        else:
            distance = max(0.3, haversine_km(start, end) * self.rng.uniform(1.2, 1.45))
            duration = distance / SPEED_KMH[vtype] * 3600 * self.rng.uniform(0.85, 1.3) + 60
        return int(round(duration)), round(distance, 2)

    def _price(self, vtype, duration_s):
        fee, per_min = PRICING[vtype]
        return round(fee + per_min * math.ceil(duration_s / 60), 2)

    def build_trip(self, t0, city=None, user=None, start=None, end=None, vtype=None,
                   allow_incidents=True, kind=None):
        """Construit la liste des événements (dict, event_ts) d'un trajet commençant à t0."""
        net, rng = self.net, self.rng
        hour = datetime.fromtimestamp(t0, tz=timezone.utc).hour
        if city is None:
            city = rng.choices(net.cities, weights=net.city_weights)[0]
        if start is None:
            start, kind = net.pick_start(city, hour)
        if end is None:
            end = net.pick_end(start, hour, kind)
        if user is None:
            user = rng.choice(net.users[city])
        vid, vtype = net.pick_vehicle(city, vtype)
        trip_id = self._new_trip_id()
        base = self._base(trip_id, user, vid, vtype, start, city)
        battery = net.current_battery(vid, vtype)

        events = []

        def ev(status, ts, **extra):
            e = dict(base)
            e["status"] = status
            e["battery_pct"] = battery
            e["event_time"] = iso(ts)
            e.update(extra)
            events.append((e, ts))

        ev("RESERVED", t0)
        self.stats["trips"] += 1
        self.stats[f"kind_{kind}"] += 1

        if allow_incidents and rng.random() < P_CANCEL:
            ev("CANCELLED", t0 + rng.uniform(30, 600))
            return events, None

        t_unlock = t0 + rng.uniform(20, 360)
        ev("UNLOCKED", t_unlock)

        p_fault = P_FAULT_FAULTY_VEHICLE if vid == net.faulty_vehicle else P_FAULT
        if allow_incidents and rng.random() < p_fault:
            ev("FAULT_REPORTED", t_unlock + rng.uniform(15, 240))
            if vid == net.faulty_vehicle:
                self.stats["faulty_vehicle_faults"] += 1
            return events, None

        duration, distance = self._ride(start, end, vtype)
        if battery is not None:
            battery = max(5, int(round(battery - distance * BATTERY_DRAIN_PER_KM[vtype])))
            net.battery[vid] = battery
        t_end = t_unlock + duration
        ev("ENDED", t_end, end_station=end["station_id"], duration_s=duration,
           distance_km=distance, price_mad=self._price(vtype, duration))
        if start["station_id"] == DRAIN_STATION:
            self.stats["drain_departures"] += 1
        if start["station_id"] == end["station_id"]:
            self.stats["self_loops"] += 1
        return events, t_end

    def build_tourist_loop(self, t0):
        """Un même usager enchaîne A -> B -> C -> A à Marrakech."""
        net, rng = self.net, self.rng
        a, b, c = (net.stations[s] for s in LOOP_STATIONS)
        user = rng.choice(net.users["Marrakech"])
        vtype = rng.choices(VEHICLE_TYPES, weights=[0.3, 0.5, 0.2])[0]
        all_events, t = [], t0
        for s, e in ((a, b), (b, c), (c, a)):
            evs, t_end = self.build_trip(t, city="Marrakech", user=user, start=s, end=e,
                                         vtype=vtype, allow_incidents=False, kind="tourist_loop")
            all_events.extend(evs)
            t = t_end + rng.uniform(120, 600)     # visite puis nouveau trajet
        self.stats["tourist_loops"] += 1
        return all_events

    def new_trip_events(self, t0):
        hour = datetime.fromtimestamp(t0, tz=timezone.utc).hour
        city = self.rng.choices(self.net.cities, weights=self.net.city_weights)[0]
        if city == "Marrakech" and 8 <= hour < 20 and self.rng.random() < P_TOURIST_LOOP:
            return self.build_tourist_loop(t0)
        events, _ = self.build_trip(t0, city=city)
        return events


class Emitter:
    """File de priorité sur l'instant d'émission ; injecte retards et doublons."""

    def __init__(self, rng):
        self.rng = rng
        self.heap = []
        self.seq = 0
        self.stats = Counter()

    def push(self, event, event_ts):
        emit_ts = event_ts
        if self.rng.random() < P_LATE:
            emit_ts += self.rng.uniform(30, MAX_LATE_S)
            self.stats["late"] += 1
        self._push(emit_ts, event)
        if self.rng.random() < P_DUPLICATE:
            dup_ts = min(emit_ts + self.rng.uniform(1, 120), event_ts + MAX_LATE_S)
            self._push(dup_ts, dict(event))
            self.stats["duplicates"] += 1

    def _push(self, emit_ts, event):
        self.seq += 1
        heapq.heappush(self.heap, (emit_ts, self.seq, event))

    def pop_until(self, ts):
        while self.heap and self.heap[0][0] <= ts:
            emit_ts, _, event = heapq.heappop(self.heap)
            yield emit_ts, event


def load_stations(path):
    with open(path, encoding="utf-8") as f:
        return [json.loads(line) for line in f if line.strip()]


# --------------------------------------------------------------------------- #
# Mode file
# --------------------------------------------------------------------------- #
def run_file(args, factory, emitter):
    rng = factory.rng
    t = parse_iso(args.start)
    lam_max = args.trips_per_hour * max(HOUR_PROFILE) / (sum(HOUR_PROFILE) / 24) / 3600.0
    out = Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    written = 0
    statuses = Counter()
    first_ts = last_ts = None
    with out.open("w", encoding="utf-8") as f:
        while written < args.n:
            # processus de Poisson non homogène (méthode d'amincissement)
            t += rng.expovariate(lam_max)
            hour = datetime.fromtimestamp(t, tz=timezone.utc).hour
            if rng.random() > HOUR_PROFILE[hour] / max(HOUR_PROFILE):
                continue
            for emit_ts, event in emitter.pop_until(t):
                f.write(json.dumps(event, ensure_ascii=False) + "\n")
                statuses[event["status"]] += 1
                first_ts = first_ts or event["event_time"]
                last_ts = event["event_time"]
                written += 1
                if written >= args.n:
                    break
            for event, ets in factory.new_trip_events(t):
                emitter.push(event, ets)

    print(f"{written} événements écrits dans {out}")
    print(f"  période simulée : {first_ts} -> {last_ts}")
    print(f"  statuts         : {dict(statuses)}")
    print_scenarios(factory, emitter)


# --------------------------------------------------------------------------- #
# Mode kafka
# --------------------------------------------------------------------------- #
def run_kafka(args, factory, emitter):
    try:
        from kafka import KafkaProducer
    except ImportError:
        sys.exit("Module kafka-python manquant : pip install kafka-python")

    producer = KafkaProducer(
        bootstrap_servers=args.bootstrap,
        key_serializer=lambda k: k.encode("utf-8"),
        value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
        acks="all",
        linger_ms=10,
    )
    rng = factory.rng
    # --rate est un débit réel (horloge murale) : on le ramène au temps simulé
    trips_per_s = args.rate / EVENTS_PER_TRIP / args.speed
    wall0 = time.time()
    sim0 = parse_iso(args.start) if args.start_kafka else wall0

    def sim_now():
        return sim0 + (time.time() - wall0) * args.speed

    # Pré-simulation de la dernière heure : les trajets déjà en cours produiront
    # leurs UNLOCKED/ENDED dès le démarrage -> débit stable immédiatement.
    # Les événements dont l'émission est déjà passée sont ignorés (jamais envoyés).
    next_trip = sim_now() - 3600
    while next_trip < sim_now():
        for event, ets in factory.new_trip_events(next_trip):
            emitter.push(event, ets)
        next_trip += rng.expovariate(trips_per_s)
    skipped = sum(1 for _ in emitter.pop_until(sim_now()))
    factory.stats.clear()
    emitter.stats.clear()
    print(f"Pré-simulation : {skipped} événements passés ignorés, {len(emitter.heap)} en attente")

    sent, last_report = 0, time.time()
    print(f"Publication sur {args.bootstrap} / topic '{args.topic}' à ~{args.rate} évén./s (Ctrl+C pour arrêter)")
    try:
        while args.n == 0 or sent < args.n:
            # émet tout ce qui est dû avant le prochain départ de trajet
            while emitter.heap and emitter.heap[0][0] <= next_trip:
                due = emitter.heap[0][0]
                wait = (due - sim_now()) / args.speed
                if wait > 0:
                    time.sleep(wait)
                for _, event in emitter.pop_until(due):
                    producer.send(args.topic, key=event["trip_id"], value=event)
                    sent += 1
            wait = (next_trip - sim_now()) / args.speed
            if wait > 0:
                time.sleep(wait)
            for event, ets in factory.new_trip_events(next_trip):
                emitter.push(event, ets)
            next_trip += rng.expovariate(trips_per_s)
            if time.time() - last_report >= 10:
                el = time.time() - wall0
                print(f"[{iso(sim_now())}] {sent} événements envoyés ({sent / el:.1f}/s), "
                      f"en attente : {len(emitter.heap)}", flush=True)
                last_report = time.time()
    except KeyboardInterrupt:
        print("\nArrêt demandé.")
    finally:
        producer.flush()
        producer.close()
        print(f"{sent} événements publiés.")
        print_scenarios(factory, emitter)


def print_scenarios(factory, emitter):
    s, e = factory.stats, emitter.stats
    print("  scénarios       :")
    print(f"    trajets générés              : {s['trips']}")
    print(f"    trajets pendulaires          : {s['kind_pendular']}")
    print(f"    départs station {DRAIN_STATION}   : {s['drain_departures']} (aucune arrivée)")
    print(f"    boucles touristiques         : {s['tourist_loops']} ({' -> '.join(LOOP_STATIONS + LOOP_STATIONS[:1])})")
    print(f"    pannes véhicule {factory.net.faulty_vehicle}    : {s['faulty_vehicle_faults']}")
    print(f"    trajets départ = arrivée     : {s['self_loops']}")
    print(f"    événements en retard         : {e['late']}")
    print(f"    doublons injectés            : {e['duplicates']}")


def main():
    here = Path(__file__).resolve().parent
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--mode", choices=["file", "kafka"], required=True)
    ap.add_argument("--n", type=int, default=None,
                    help="nombre d'événements (défaut : 50000 en mode file, illimité en mode kafka)")
    ap.add_argument("--out", default=str(here.parent / "data" / "trips_history.jsonl"))
    ap.add_argument("--stations", default=str(here.parent / "data" / "stations.json"))
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--start", default="2026-11-09T00:00:00Z",
                    help="début de la période simulée (mode file)")
    ap.add_argument("--trips-per-hour", type=float, default=100.0,
                    help="intensité moyenne des départs en mode file")
    ap.add_argument("--bootstrap", default="kafka:9092")
    ap.add_argument("--topic", default="trips")
    ap.add_argument("--rate", type=float, default=20.0, help="événements par seconde (mode kafka)")
    ap.add_argument("--speed", type=float, default=1.0,
                    help="accélération du temps simulé en mode kafka (1 = temps réel)")
    ap.add_argument("--run-id", default=None,
                    help="préfixe des trip_id en mode kafka (défaut : date et heure UTC du lancement)")
    ap.add_argument("--start-kafka", action="store_true",
                    help="en mode kafka, partir de --start au lieu de l'heure courante")
    args = ap.parse_args()
    if args.n is None:
        args.n = 50000 if args.mode == "file" else 0

    rng = random.Random(args.seed)
    net = Network(load_stations(args.stations), rng)
    run_id = ""
    if args.mode == "kafka":
        run_id = args.run_id or datetime.now(timezone.utc).strftime("%Y%m%d%H%M%S")
        print(f"Identifiant de lancement : {run_id} (trip_id = T-{run_id}-00000001, ...)")
    factory = TripFactory(net, rng, run_id)
    emitter = Emitter(rng)
    if args.mode == "file":
        run_file(args, factory, emitter)
    else:
        run_kafka(args, factory, emitter)


if __name__ == "__main__":
    main()
