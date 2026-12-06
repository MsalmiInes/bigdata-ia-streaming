import React, { useEffect, useState } from 'react';
import { PIG, HIVE_TABLES, HIVE_PLANS, FORMATS, PIG_VS_PANDAS, ALS_WORKERS, COMPONENTS } from './static.js';

const fmt = (n) => (n === null || n === undefined ? '-' : Number(n).toLocaleString('fr-FR'));
const f2 = (n, d = 4) => (n === null || n === undefined ? '-' : Number(n).toFixed(d).replace('.', ','));

function Stat({ v, l, red }) {
  return (
    <div className={'card stat' + (red ? ' red' : '')}>
      <div className="v">{v}</div>
      <div className="l">{l}</div>
    </div>
  );
}

function Bar({ label, value, max, color = '#0ea5e9', text }) {
  const w = max > 0 ? Math.max(2, (value / max) * 100) : 0;
  return (
    <div className="bar">
      <div className="lab">{label}</div>
      <div className="track"><div className="fill" style={{ width: w + '%', background: color }} /></div>
      <div className="val">{text ?? f2(value)}</div>
    </div>
  );
}

/* ---------------- Pipeline ---------------- */
function Pipeline({ data }) {
  const [sel, setSel] = useState('hdfs');
  const c = COMPONENTS.find((x) => x.id === sel);
  const k = data && data.check;
  return (
    <>
      <h2>Architecture du pipeline</h2>
      <p className="muted">Cliquez sur un composant pour voir pourquoi on l'utilise, comment il fonctionne et son rôle.</p>
      <div className="card">
        <div className="flow">
          {COMPONENTS.map((x, i) => (
            <React.Fragment key={x.id}>
              <div className={'node' + (sel === x.id ? ' sel' : '')} style={{ background: x.color }} onClick={() => setSel(x.id)}>
                <b>{x.name}</b><span>{x.sub}</span>
              </div>
              {i < COMPONENTS.length - 1 && <div className="arrow">➜</div>}
            </React.Fragment>
          ))}
        </div>
        <dl className="detail">
          <dt>Pourquoi</dt><dd>{c.why}</dd>
          <dt>Comment ça marche</dt><dd>{c.how}</dd>
          <dt>Rôle dans le projet</dt><dd>{c.role}</dd>
        </dl>
      </div>

      <h2 style={{ marginTop: 26 }}>État actuel des données (lu par Spark)</h2>
      {k ? (
        <>
          <div className="grid g3">
            <Stat v={fmt(k.n_ratings)} l="notes lues depuis Hive" />
            <Stat v={fmt(k.n_users)} l="utilisateurs" />
            <Stat v={fmt(k.n_movies)} l="films" />
            <Stat v={f2(k.density * 100, 1) + ' %'} l="densité de la matrice utilisateur × film" />
            <Stat v={f2(k.rating_mean, 3)} l="note moyenne" />
            <Stat v={f2(k.churn_rate * 100, 1) + ' %'} l="taux de désabonnement" />
          </div>
          <div className="card" style={{ marginTop: 16 }}>
            <h3>Contrôles de qualité Spark</h3>
            <div className="list">
              {Object.entries(k.checks).map(([name, ok]) => (
                <span key={name} className={'badge' + (ok ? '' : ' warn')}>{ok ? '✓' : '✗'} {name}</span>
              ))}
            </div>
            <p className="muted">Spark {k.spark_version} · {k.master} · {k.executors} exécuteur(s)</p>
          </div>
        </>
      ) : <div className="note">Données Spark non chargées. Lancez <b>python3 make_data.py</b>.</div>}
    </>
  );
}

/* ---------------- Pig ---------------- */
function Pig() {
  const max = Math.max(...PIG.map((p) => p.rejets + p.doublons), 1);
  return (
    <>
      <h2>Pig : nettoyage des données</h2>
      <div className="grid g3">
        <Stat v="99 293" l="notes propres" />
        <Stat v="709" l="notes rejetées (note_manquante_ou_invalide)" red />
        <Stat v="384" l="doublons supprimés" />
      </div>
      <div className="card" style={{ marginTop: 16 }}>
        <h3>Rapport pig/report.sh (jeu small) : 10 OK / 0 KO</h3>
        <table>
          <thead><tr><th>Table</th><th className="n">Brut</th><th className="n">Propre</th><th className="n">Rejets</th><th className="n">Doublons</th></tr></thead>
          <tbody>
            {PIG.map((p) => (
              <tr key={p.table} className={p.rejets > 0 ? 'hl' : ''}>
                <td>{p.table}</td><td className="n">{fmt(p.brut)}</td><td className="n">{fmt(p.propre)}</td>
                <td className="n">{fmt(p.rejets)}</td><td className="n">{fmt(p.doublons)}</td>
              </tr>
            ))}
          </tbody>
        </table>
      </div>
      <div className="card" style={{ marginTop: 16 }}>
        <h3>Lignes écartées par table (rejets + doublons)</h3>
        {PIG.map((p) => <Bar key={p.table} label={p.table} value={p.rejets + p.doublons} max={max} color="#f59e0b" text={fmt(p.rejets + p.doublons)} />)}
      </div>
      <div className="card" style={{ marginTop: 16 }}>
        <h3>Exemple : la note -1 de l'utilisateur 251 sur le film 454</h3>
        <div className="code">{`raw      251,454,-1,2025-07-05 07:20:23
clean    (absente)
rejects  251,454,-1.0,2025-07-05 07:20:23,note_manquante_ou_invalide`}</div>
        <p className="muted">Pig convertit la note en décimal (-1.0) : ce n'est pas une erreur. La ligne n'est pas perdue, elle est conservée avec son motif.</p>
      </div>
    </>
  );
}

/* ---------------- Hive ---------------- */
function Hive() {
  const maxP = Math.max(...HIVE_PLANS.map((p) => p.abonnes));
  const maxF = Math.max(...FORMATS.map((f) => f.csv));
  return (
    <>
      <h2>Hive : entrepôt SQL</h2>
      <div className="grid g3">
        <Stat v="18" l="tables" />
        <Stat v="×5,1" l="ORC plus compact que le CSV (large)" />
        <Stat v="3" l="tables ml_ qui alimentent Spark" />
      </div>
      <div className="grid g2" style={{ marginTop: 16 }}>
        <div className="card">
          <h3>Abonnés et résiliés par formule</h3>
          {HIVE_PLANS.map((p) => (
            <div key={p.plan} style={{ marginBottom: 6 }}>
              <Bar label={p.plan + ' · abonnés'} value={p.abonnes} max={maxP} color="#10b981" text={fmt(p.abonnes)} />
              <Bar label={p.plan + ' · résiliés'} value={p.resilies} max={maxP} color="#E5484D" text={fmt(p.resilies)} />
            </div>
          ))}
          <p className="muted">Requête : SELECT plan, COUNT(*) … FROM subscriptions_orc GROUP BY plan</p>
        </div>
        <div className="card">
          <h3>Taille de la table ratings (Mo)</h3>
          {FORMATS.map((f) => (
            <div key={f.jeu} style={{ marginBottom: 6 }}>
              <div className="muted"><b>{f.jeu}</b></div>
              <Bar label="CSV" value={f.csv} max={maxF} color="#94a3b8" text={f2(f.csv, 2)} />
              <Bar label="Parquet" value={f.parquet} max={maxF} color="#14b8a6" text={f2(f.parquet, 2)} />
              <Bar label="ORC" value={f.orc} max={maxF} color="#E5484D" text={f2(f.orc, 2)} />
            </div>
          ))}
        </div>
      </div>
      <div className="card" style={{ marginTop: 16 }}>
        <h3>Les 18 tables</h3>
        {Object.entries(HIVE_TABLES).map(([grp, list]) => (
          <div key={grp} style={{ marginBottom: 8 }}>
            <div className="muted">{grp}</div>
            <div className="list">{list.map((t) => <span key={t} className="badge gray">{t}</span>)}</div>
          </div>
        ))}
      </div>
    </>
  );
}

/* ---------------- Spark ---------------- */
function Spark({ data }) {
  if (!data || !data.als) return <div className="note">Résultats Spark non chargés. Lancez <b>python3 make_data.py</b>.</div>;
  const a = data.als, ch = data.churn;
  const base = Object.entries(a.baselines_rmse).map(([k, v]) => ({ k, v }));
  base.push({ k: 'ALS (rang ' + a.best_params.rank + ', reg ' + a.best_params.regParam + ')', v: a.als_rmse, als: true });
  const maxR = Math.max(...base.map((b) => b.v));
  const rank = Object.entries(a.ranking).map(([k, v]) => ({ k, ...v }));
  const maxP = Math.max(...rank.map((r) => r.precision));
  const grid = [...a.cv_grid].sort((x, y) => x.cv_rmse - y.cv_rmse);
  const imp = ch ? ch.feature_importance.slice(0, 8) : [];
  return (
    <>
      <h2>Spark MLlib : recommandation (ALS)</h2>
      <div className="grid g3">
        <Stat v={f2(a.als_rmse)} l="RMSE de l'ALS" />
        <Stat v={f2((1 - a.als_rmse / Math.min(...Object.values(a.baselines_rmse))) * 100, 1) + ' %'} l="d'erreur en moins que la meilleure méthode simple" />
        <Stat v={f2(a.lift_vs_random, 1) + ' ×'} l="mieux que le hasard (Precision@5)" red />
      </div>
      <div className="grid g2" style={{ marginTop: 16 }}>
        <div className="card">
          <h3>Erreur de prédiction (RMSE, plus bas = mieux)</h3>
          {base.map((b) => <Bar key={b.k} label={b.k} value={b.v} max={maxR} color={b.als ? '#E5484D' : '#94a3b8'} />)}
        </div>
        <div className="card">
          <h3>Classement : Precision@5</h3>
          {rank.map((r) => <Bar key={r.k} label={r.k} value={r.precision} max={maxP} color={r.k.startsWith('ALS') ? '#E5484D' : '#94a3b8'} />)}
        </div>
      </div>
      <div className="card" style={{ marginTop: 16 }}>
        <h3>Validation croisée : 9 combinaisons × 3 plis ({f2(a.cv_seconds, 1)} s)</h3>
        <table>
          <thead><tr><th>Rang</th><th>regParam</th><th>maxIter</th><th className="n">RMSE (CV)</th></tr></thead>
          <tbody>
            {grid.map((g, i) => (
              <tr key={i} className={i === 0 ? 'hl' : ''}>
                <td>{g.rank}</td><td>{g.regParam}</td><td>{g.maxIter}</td><td className="n">{f2(g.cv_rmse)}</td>
              </tr>
            ))}
          </tbody>
        </table>
        <p className="muted">Entraînement ALS seul : {f2(a.bench_fit_seconds, 1)} s · {fmt(a.n_train)} notes d'entraînement · {fmt(a.n_test)} de test · {fmt(a.n_users)} utilisateurs lors du dernier calcul.</p>
      </div>

      {ch && (
        <>
          <h2 style={{ marginTop: 26 }}>Classification : prédiction du désabonnement (bonus)</h2>
          <div className="card">
            <p className="muted">{fmt(ch.n)} utilisateurs · {f2(ch.prevalence * 100, 1)} % de résiliés · {ch.features.length} variables · étiquette <b>churned</b> préparée par Hive</p>
            <table>
              <thead><tr><th>Modèle</th><th className="n">AUC test</th><th className="n">AUC-PR</th><th className="n">Rappel</th><th className="n">Précision</th><th className="n">AUC CV-5</th></tr></thead>
              <tbody>
                {Object.entries(ch.models).map(([name, m]) => (
                  <tr key={name}>
                    <td>{name}</td><td className="n">{f2(m.auc_roc, 3)}</td><td className="n">{f2(m.auc_pr, 3)}</td>
                    <td className="n">{f2(m.recall, 2)}</td><td className="n">{f2(m.precision, 2)}</td><td className="n">{f2(m.cv5_auc_all, 3)}</td>
                  </tr>
                ))}
                <tr><td>Hasard</td><td className="n">{f2(ch.baselines.auc_random, 3)}</td><td colSpan="4" className="muted">référence</td></tr>
              </tbody>
            </table>
            <div className="note">
              AUC de {f2(ch.best_cv5_auc, 3)} : proche du hasard. Le désabonnement des données synthétiques est quasi aléatoire. C'est une limite du jeu de données, pas du modèle.
            </div>
          </div>
          <div className="card" style={{ marginTop: 16 }}>
            <h3>Variables les plus importantes (Random Forest)</h3>
            {imp.map((i) => <Bar key={i.feature} label={i.feature} value={i.importance} max={imp[0].importance} color="#0ea5e9" />)}
          </div>
        </>
      )}
    </>
  );
}

/* ---------------- Recommandations ---------------- */
function Reco({ data }) {
  const [input, setInput] = useState('1');
  const [uid, setUid] = useState('1');
  if (!data) return <div className="note">Données non chargées. Lancez <b>python3 make_data.py</b>.</div>;
  const recs = data.recs[uid];
  const liked = data.liked[uid] || [];
  const known = data.check && data.check.n_users;
  const go = (e) => { e && e.preventDefault(); setUid(String(parseInt(input, 10) || '')); };
  const quick = (u) => { setInput(String(u)); setUid(String(u)); };
  return (
    <>
      <h2>Recommandations par utilisateur</h2>
      <form className="search" onSubmit={go}>
        <input type="number" min="1" value={input} onChange={(e) => setInput(e.target.value)} aria-label="Numéro d'utilisateur" />
        <button className="btn" type="submit">Afficher</button>
        {[1, 251, 1001].map((u) => <button key={u} type="button" className="btn alt" onClick={() => quick(u)}>Utilisateur {u}</button>)}
      </form>
      <div className="grid g2">
        <div className="card">
          <h3>Films préférés de l'utilisateur {uid || '?'} (notes valides ≥ 4,5)</h3>
          {liked.length === 0 && <p className="muted">Aucune note ≥ 4,5 trouvée pour cet utilisateur.</p>}
          {liked.map((f) => (
            <div className="film" key={f.movie_id}>
              <div>{f.title}<br /><small>{f.genres}</small></div>
              <div className="score">{f2(f.rating, 1)}</div>
            </div>
          ))}
        </div>
        <div className="card">
          <h3>Les 5 films recommandés par le modèle</h3>
          {!recs && <div className="note">Aucune recommandation pour cet utilisateur dans <b>recommendations_top.csv</b>.{uid === '1001' && ' Lancez bash spark/run_all.sh 02 puis python3 make_data.py.'}</div>}
          {recs && recs.map((f) => (
            <div className="film" key={f.movie_id}>
              <div>{f.rank}. {f.title}<br /><small>{f.genres}</small></div>
              <div className="score">{f2(f.pred, 2)}</div>
            </div>
          ))}
        </div>
      </div>
      <p className="muted" style={{ marginTop: 12 }}>
        {Object.keys(data.recs).length} utilisateurs ont des recommandations{known ? ` · Hive contient ${fmt(known)} utilisateurs` : ''} · données générées le {data.generated_at}.
        Le modèle n'a pas lu les genres : il les déduit uniquement des notes de tous les utilisateurs (filtrage collaboratif).
      </p>
    </>
  );
}

/* ---------------- Benchmark ---------------- */
function Benchmark() {
  const lg = (v) => Math.log10(v + 1);
  const maxL = lg(Math.max(...PIG_VS_PANDAS.map((p) => p.pig)));
  return (
    <>
      <h2>Benchmark : le Big Data a-t-il un intérêt ici ?</h2>
      <div className="grid g3">
        <Stat v="42,9 s" l="pandas, 5 millions de notes (une seule machine)" />
        <Stat v="6 082 s" l="Pig, mêmes 5 millions de notes" red />
        <Stat v="≈ 12 M" l="notes : seuil estimé (extrapolation) où pandas saturerait ce PC" />
      </div>
      <div className="card" style={{ marginTop: 16 }}>
        <h3>Pig contre pandas (échelle logarithmique)</h3>
        {PIG_VS_PANDAS.map((p) => (
          <div key={p.jeu} style={{ marginBottom: 6 }}>
            <div className="muted"><b>{p.jeu}</b> · {p.notes} notes</div>
            <Bar label="pandas" value={lg(p.pandas)} max={maxL} color="#14b8a6" text={f2(p.pandas, 1) + ' s'} />
            <Bar label="Pig (4 scripts)" value={lg(p.pig)} max={maxL} color="#E5484D" text={fmt(Math.round(p.pig)) + ' s'} />
          </div>
        ))}
      </div>
      <div className="card" style={{ marginTop: 16 }}>
        <h3>Spark ALS : 1 worker contre 2 workers (secondes)</h3>
        <table>
          <thead><tr><th>Jeu</th><th className="n">1 worker</th><th className="n">2 workers</th><th className="n">Accélération</th></tr></thead>
          <tbody>{ALS_WORKERS.map((r) => (
            <tr key={r.jeu}><td>{r.jeu}</td><td className="n">{f2(r.w1, 1)}</td><td className="n">{f2(r.w2, 1)}</td><td className="n">{r.acc}</td></tr>
          ))}</tbody>
        </table>
        <div className="note">Les 2 workers partagent les mêmes processeurs et le même disque : le cluster est simulé sur un seul PC, d'où l'absence de gain. Le Big Data devient nécessaire quand les données dépassent la mémoire d'une machine.</div>
      </div>
    </>
  );
}

/* ---------------- App ---------------- */
const TABS = [
  ['pipeline', 'Pipeline'], ['pig', 'Pig'], ['hive', 'Hive'], ['spark', 'Spark'], ['reco', 'Recommandations'], ['bench', 'Benchmark'],
];

export default function App() {
  const [tab, setTab] = useState('pipeline');
  const [data, setData] = useState(null);
  const [err, setErr] = useState(null);

  useEffect(() => {
    fetch('data.json?t=' + Date.now())
      .then((r) => (r.ok ? r.json() : Promise.reject(new Error('data.json introuvable'))))
      .then(setData)
      .catch((e) => setErr(e.message));
  }, []);

  return (
    <>
      <header>
        <h1>bigdata-ia-streaming</h1>
        <p>HDFS · Pig · Hive · Spark · Benchmark{data ? ` · données du ${data.generated_at}` : ''}</p>
        <div className="tabs" role="tablist">
          {TABS.map(([id, label]) => (
            <button key={id} role="tab" aria-selected={tab === id} className={'tab' + (tab === id ? ' active' : '')} onClick={() => setTab(id)}>{label}</button>
          ))}
        </div>
      </header>
      <main>
        {err && <div className="note">Impossible de lire data.json ({err}). Lancez <b>python3 make_data.py</b> dans le dossier dashboard.</div>}
        {tab === 'pipeline' && <Pipeline data={data} />}
        {tab === 'pig' && <Pig />}
        {tab === 'hive' && <Hive />}
        {tab === 'spark' && <Spark data={data} />}
        {tab === 'reco' && <Reco data={data} />}
        {tab === 'bench' && <Benchmark />}
      </main>
    </>
  );
}
