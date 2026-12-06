#!/usr/bin/env python3
"""Lit les VRAIS fichiers du projet et écrit public/data.json pour le tableau de bord.

À lancer depuis le dossier dashboard/ :   python3 make_data.py
À relancer après chaque exécution de Spark (spark/run_all.sh 02) pour rafraîchir l'interface.
"""
import csv, json, os, datetime

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
RES = os.path.join(ROOT, "spark", "results")
GEN = os.path.join(ROOT, "data", "generated", "small")
OUT = os.path.join(os.path.dirname(__file__), "public", "data.json")

# Notes ajoutées à la main dans Hive pendant la démo (elles ne sont pas dans ratings.csv)
EXTRA_RATINGS = {1001: [(67, 5.0), (135, 5.0), (193, 5.0), (340, 5.0), (113, 4.5)]}


def load_json(name):
    path = os.path.join(RES, name)
    if not os.path.exists(path):
        print("  [!] manquant :", path)
        return None
    with open(path, encoding="utf-8") as f:
        return json.load(f)


def main():
    movies = {}
    with open(os.path.join(GEN, "movies.csv"), encoding="utf-8") as f:
        for r in csv.DictReader(f):
            movies[int(r["movie_id"])] = {"title": r["title"], "genres": r["genres"]}

    # Films préférés : uniquement les notes VALIDES (0.5 à 5), comme après le nettoyage Pig
    best = {}
    with open(os.path.join(GEN, "ratings.csv"), encoding="utf-8") as f:
        for r in csv.DictReader(f):
            try:
                u, m, v = int(r["user_id"]), int(r["movie_id"]), float(r["rating"])
            except ValueError:
                continue
            if 0.5 <= v <= 5.0 and v >= 4.5:
                best.setdefault(u, {})[m] = v
    for u, lst in EXTRA_RATINGS.items():
        for m, v in lst:
            if v >= 4.5:
                best.setdefault(u, {})[m] = v

    liked = {}
    for u, d in best.items():
        top = sorted(d.items(), key=lambda kv: (-kv[1], kv[0]))[:5]
        liked[str(u)] = [
            {"movie_id": m, "rating": v, **movies.get(m, {"title": f"Movie {m}", "genres": "?"})}
            for m, v in top
        ]

    recs = {}
    with open(os.path.join(RES, "recommendations_top.csv"), encoding="utf-8") as f:
        for r in csv.DictReader(f):
            recs.setdefault(r["user_id"], []).append({
                "rank": int(r["rank"]), "movie_id": int(r["movie_id"]), "title": r["title"],
                "genres": r["genres"], "pred": float(r["predicted_rating"]),
            })
    for k in recs:
        recs[k].sort(key=lambda x: x["rank"])

    data = {
        "generated_at": datetime.datetime.now().strftime("%d/%m/%Y %H:%M"),
        "als": load_json("als_metrics.json"),
        "churn": load_json("churn_metrics.json"),
        "check": load_json("data_check.json"),
        "recs": recs,
        "liked": liked,
    }
    os.makedirs(os.path.dirname(OUT), exist_ok=True)
    with open(OUT, "w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False)
    print(f"OK : {OUT}")
    print(f"     {len(recs)} utilisateurs avec recommandations, {len(liked)} avec films préférés")
    if "1001" not in recs:
        print("     (utilisateur 1001 absent des recommandations : lancez bash spark/run_all.sh 02)")


main()
