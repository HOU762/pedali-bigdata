#!/usr/bin/env python3
"""
Génère le référentiel statique stations.json (400 stations Pedali.ma).

Format : JSON Lines (un objet JSON par ligne, 400 lignes), directement lisible
par spark.read.json() et par json.loads() ligne à ligne.

Champs : station_id, name, city, district, zone_type, capacity, latitude, longitude

Usage :
    python gen_stations.py --out ../data/stations.json --seed 42
"""
import argparse
import json
import math
import random
from pathlib import Path

# (district, zone_type, lat, lon, poids) ; le premier district de chaque ville
# est la gare principale (station de référence pour ShortestPaths, Partie 6).
CITIES = {
    "Casablanca": {
        "code": "CAS",
        "n": 140,
        "districts": [
            ("Casa-Voyageurs", "gare", 33.5893, -7.5906, 3),
            ("Casa-Port", "gare", 33.5993, -7.6129, 3),
            ("Maarif", "centre_affaires", 33.5820, -7.6330, 9),
            ("Casablanca Finance City", "centre_affaires", 33.5665, -7.6610, 7),
            ("Sidi Maarouf", "centre_affaires", 33.5300, -7.6400, 7),
            ("Centre-ville", "tourisme", 33.5950, -7.6190, 7),
            ("Habous", "tourisme", 33.5780, -7.5980, 4),
            ("Ain Diab", "plage", 33.5910, -7.6800, 7),
            ("Ain Chock", "universite", 33.5450, -7.6000, 7),
            ("Hay Hassani", "residentiel", 33.5600, -7.6800, 9),
            ("Oulfa", "residentiel", 33.5480, -7.6750, 8),
            ("Sidi Moumen", "residentiel", 33.5850, -7.5200, 8),
            ("Sidi Bernoussi", "residentiel", 33.6080, -7.5100, 8),
            ("Hay Mohammadi", "residentiel", 33.5980, -7.5650, 8),
            ("Bourgogne", "residentiel", 33.5960, -7.6380, 7),
            ("Belvedere", "residentiel", 33.5960, -7.5800, 6),
            ("Californie", "residentiel", 33.5330, -7.6200, 7),
            ("Oasis", "residentiel", 33.5550, -7.6280, 7),
        ],
    },
    "Rabat": {
        "code": "RAB",
        "n": 100,
        "districts": [
            ("Rabat-Ville", "gare", 34.0160, -6.8350, 3),
            ("Rabat-Agdal Gare", "gare", 34.0000, -6.8500, 3),
            ("Centre-ville Rabat", "centre_affaires", 34.0200, -6.8350, 7),
            ("Hay Riad", "centre_affaires", 33.9600, -6.8750, 9),
            ("Tour Hassan", "tourisme", 34.0240, -6.8220, 5),
            ("Kasbah des Oudayas", "tourisme", 34.0320, -6.8360, 5),
            ("Plage de Rabat", "plage", 34.0300, -6.8450, 5),
            ("Agdal", "universite", 33.9970, -6.8550, 9),
            ("Madinat Al Irfane", "universite", 33.9810, -6.8650, 8),
            ("Souissi", "residentiel", 33.9800, -6.8300, 7),
            ("Yacoub El Mansour", "residentiel", 34.0050, -6.8850, 9),
            ("Akkari", "residentiel", 34.0080, -6.8650, 7),
            ("Takaddoum", "residentiel", 34.0000, -6.8150, 8),
            ("Youssoufia", "residentiel", 33.9950, -6.8050, 7),
        ],
    },
    "Marrakech": {
        "code": "RAK",
        "n": 90,
        "districts": [
            ("Gare de Marrakech", "gare", 31.6300, -8.0160, 4),
            ("Jemaa el-Fna", "tourisme", 31.6258, -7.9891, 7),
            ("Jardin Majorelle", "tourisme", 31.6417, -8.0033, 6),
            ("Menara", "tourisme", 31.6150, -8.0230, 6),
            ("Koutoubia", "tourisme", 31.6240, -7.9937, 5),
            ("Palmeraie", "tourisme", 31.6700, -7.9700, 5),
            ("Gueliz", "centre_affaires", 31.6340, -8.0100, 9),
            ("Hivernage", "centre_affaires", 31.6230, -8.0130, 6),
            ("Universite Cadi Ayyad", "universite", 31.6450, -8.0200, 8),
            ("Daoudiate", "residentiel", 31.6500, -8.0050, 8),
            ("Massira", "residentiel", 31.6100, -8.0650, 9),
            ("Mhamid", "residentiel", 31.5900, -8.0300, 8),
            ("Sidi Youssef Ben Ali", "residentiel", 31.6100, -7.9700, 7),
            ("Targa", "residentiel", 31.6450, -8.0500, 6),
        ],
    },
    "Tanger": {
        "code": "TNG",
        "n": 70,
        "districts": [
            ("Tanger-Ville", "gare", 35.7700, -5.7900, 4),
            ("Medina de Tanger", "tourisme", 35.7880, -5.8130, 6),
            ("Cap Spartel", "tourisme", 35.7900, -5.9230, 3),
            ("Plage Malabata", "plage", 35.7800, -5.7700, 5),
            ("Corniche de Tanger", "plage", 35.7790, -5.8000, 6),
            ("Boulevard Pasteur", "centre_affaires", 35.7790, -5.8110, 8),
            ("Tanger City Center", "centre_affaires", 35.7720, -5.7960, 6),
            ("Universite Abdelmalek Essaadi", "universite", 35.7500, -5.8400, 7),
            ("Beni Makada", "residentiel", 35.7550, -5.8250, 8),
            ("Mesnana", "residentiel", 35.7500, -5.8600, 7),
            ("Iberia", "residentiel", 35.7750, -5.8250, 6),
            ("Branes", "residentiel", 35.7600, -5.8450, 6),
        ],
    },
}

CAPACITY = {
    "gare": (30, 40),
    "centre_affaires": (20, 35),
    "universite": (20, 30),
    "tourisme": (15, 30),
    "plage": (15, 25),
    "residentiel": (10, 25),
}


def allocate(n, weights):
    """Répartit n stations entre districts proportionnellement aux poids (au moins 1 chacun)."""
    total = sum(weights)
    raw = [n * w / total for w in weights]
    alloc = [max(1, int(r)) for r in raw]
    # Ajuste au plus grand reste pour tomber exactement sur n
    rest = sorted(range(len(raw)), key=lambda i: raw[i] - int(raw[i]), reverse=True)
    i = 0
    while sum(alloc) < n:
        alloc[rest[i % len(rest)]] += 1
        i += 1
    while sum(alloc) > n:
        j = max(range(len(alloc)), key=lambda k: alloc[k])
        alloc[j] -= 1
    return alloc


def jitter(lat, lon, rng, radius_m=600):
    """Décale un point aléatoirement dans un disque de rayon radius_m."""
    r = radius_m * math.sqrt(rng.random())
    theta = rng.random() * 2 * math.pi
    dlat = (r * math.cos(theta)) / 111_320
    dlon = (r * math.sin(theta)) / (111_320 * math.cos(math.radians(lat)))
    return round(lat + dlat, 6), round(lon + dlon, 6)


def build(seed=42):
    rng = random.Random(seed)
    stations = []
    for city, spec in CITIES.items():
        districts = spec["districts"]
        alloc = allocate(spec["n"], [d[4] for d in districts])
        idx = 1
        for (district, zone, lat, lon, _), k in zip(districts, alloc):
            for j in range(k):
                first_of_city = idx == 1
                if first_of_city:
                    # Gare principale : coordonnées exactes, nom explicite
                    s_lat, s_lon = lat, lon
                    name = f"{district} (gare principale)"
                else:
                    s_lat, s_lon = jitter(lat, lon, rng)
                    name = f"{district} {j + 1:02d}"
                lo, hi = CAPACITY[zone]
                stations.append({
                    "station_id": f"S-{spec['code']}-{idx:03d}",
                    "name": name,
                    "city": city,
                    "district": district,
                    "zone_type": zone,
                    "capacity": rng.randint(lo, hi),
                    "latitude": s_lat,
                    "longitude": s_lon,
                })
                idx += 1
    return stations


def main():
    here = Path(__file__).resolve().parent
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--out", default=str(here.parent / "data" / "stations.json"))
    ap.add_argument("--seed", type=int, default=42)
    args = ap.parse_args()

    stations = build(args.seed)
    out = Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    with out.open("w", encoding="utf-8") as f:
        for s in stations:
            f.write(json.dumps(s, ensure_ascii=False) + "\n")
    print(f"{len(stations)} stations écrites dans {out}")


if __name__ == "__main__":
    main()
