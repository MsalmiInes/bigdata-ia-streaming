// Chiffres figés, copiés des sorties de terminal (pig/report.sh, requêtes Hive, docs/benchmark_resultats.md)

export const PIG = [
  { table: 'ratings', brut: 100386, propre: 99293, rejets: 709, doublons: 384 },
  { table: 'movies', brut: 500, propre: 500, rejets: 0, doublons: 0 },
  { table: 'users', brut: 1000, propre: 1000, rejets: 0, doublons: 0 },
  { table: 'subscriptions', brut: 1000, propre: 1000, rejets: 0, doublons: 0 },
  { table: 'tags', brut: 5000, propre: 5000, rejets: 0, doublons: 0 },
  { table: 'watch_logs', brut: 50000, propre: 49492, rejets: 508, doublons: 0 },
  { table: 'kafka_events', brut: 20000, propre: 20000, rejets: 0, doublons: 0 },
];

export const HIVE_TABLES = {
  'CSV (lisent clean/)': ['events_csv', 'movies_csv', 'ratings_csv', 'subscriptions_csv', 'tags_csv', 'users_csv', 'watch_logs_csv'],
  'ORC (compacts)': ['events_orc', 'movies_orc', 'ratings_orc', 'subscriptions_orc', 'tags_orc', 'users_orc', 'watch_logs_orc'],
  'Parquet': ['ratings_pq'],
  'ML (pour Spark)': ['ml_ratings', 'ml_user_features', 'ml_movie_features'],
};

export const HIVE_PLANS = [
  { plan: 'Basic', abonnes: 329, resilies: 88 },
  { plan: 'Standard', abonnes: 437, resilies: 107 },
  { plan: 'Premium', abonnes: 234, resilies: 62 },
];

export const FORMATS = [
  { jeu: 'small', csv: 3.0, orc: 0.6, parquet: 0.99 },
  { jeu: 'medium', csv: 31.75, orc: 6.24, parquet: 9.02 },
  { jeu: 'large', csv: 164.07, orc: 32.16, parquet: 45.14 },
];

export const PIG_VS_PANDAS = [
  { jeu: 'small', notes: '100 386', pandas: 0.6, pig: 8258.8 },
  { jeu: 'medium', notes: '1 003 312', pandas: 6.8, pig: 5769.5 },
  { jeu: 'large', notes: '5 016 697', pandas: 42.9, pig: 6082.2 },
];

export const ALS_WORKERS = [
  { jeu: 'small', w1: 5.6, w2: 7.3, acc: '×0,77' },
  { jeu: 'medium', w1: 10.0, w2: 13.7, acc: '×0,73' },
  { jeu: 'large', w1: 22.9, w2: 35.5, acc: '×0,65' },
];

export const COMPONENTS = [
  { id: 'csv', name: 'CSV', sub: 'Données générées', color: '#64748b',
    why: '7 fichiers synthétiques (graine 42) avec environ 1 % de lignes sales volontaires.',
    how: 'scripts/generate_data.py produit les jeux small, medium et large.',
    role: 'Matière première du pipeline.' },
  { id: 'hdfs', name: 'HDFS', sub: 'Stockage', color: '#0ea5e9',
    why: 'Stocker de gros fichiers de façon distribuée, socle commun de tous les outils.',
    how: 'Le NameNode connaît les blocs, le DataNode les stocke. Dossiers : raw, clean, rejects, features, warehouse, models.',
    role: 'Chaque outil lit son entrée et écrit sa sortie dans HDFS.' },
  { id: 'pig', name: 'Pig', sub: 'Nettoyage', color: '#f59e0b',
    why: 'Nettoyer sans écrire de MapReduce, et garder les lignes refusées avec leur motif.',
    how: 'Un script (charger, filtrer, dédoublonner) est traduit en jobs MapReduce exécutés par YARN.',
    role: 'raw → clean, rejects, features. 4 scripts.' },
  { id: 'hive', name: 'Hive', sub: 'Entrepôt SQL', color: '#10b981',
    why: 'Interroger en SQL ; ORC et Parquet sont plus compacts que le CSV.',
    how: 'Metastore PostgreSQL pour le catalogue, HiveServer2 pour les requêtes. Tables externes sur HDFS.',
    role: '18 tables, dont 3 tables ml_ qui alimentent Spark.' },
  { id: 'spark', name: 'Spark', sub: 'IA', color: '#E5484D',
    why: 'Entraîner un modèle de recommandation en calcul distribué.',
    how: 'ALS (filtrage collaboratif) apprend les goûts à partir de la matrice utilisateur × film.',
    role: 'Top 5 de films par utilisateur, plus un classifieur de désabonnement en bonus.' },
];
