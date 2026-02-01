# Projet Data Analytics – Data Lakehouse (Ventes de Vélos)

## Contexte
Ce projet est réalisé dans le cadre du module **Ecosystème Distribué**
(FAVD 2025–2026), encadré par **M. Sellami Mokhtar**.

L’objectif est de mettre en place une plateforme analytique moderne
(Data Lakehouse) afin d’analyser les ventes de vélos d’un grand
distributeur, en utilisant Apache Spark et des outils d’observabilité.

---

## Technologies utilisées
- Apache Spark (PySpark)
- Docker & Docker Compose
- Prometheus
- Grafana
- VS Code (développement)

---

## Architecture globale
Le projet repose sur une architecture distribuée composée de :
- fichiers CSV comme sources de données,
- un pipeline ETL Spark pour la transformation,
- un DataMart en schéma étoile stocké en Parquet,
- une couche d’observabilité via Prometheus et Grafana.

Flux de données :
CSV → Spark ETL → Parquet → DataMart → Analyses → Grafana

---

## Structure du projet

---

## Pipeline ETL et qualité des données
Les données sources sont fournies sous forme de fichiers CSV :
- bikes.csv
- bikeshops.csv
- orders.csv

Les étapes du pipeline ETL sont :
1. Chargement des fichiers CSV depuis la zone *raw*
2. Définition des schémas Spark
3. Contrôles de qualité :
   - suppression des doublons
   - gestion des valeurs manquantes
   - vérification de la cohérence entre les tables
4. Génération d’indicateurs de qualité (lignes rejetées, taux de nulls)
5. Écriture des données nettoyées au format Parquet

---

## DataMart – Schéma en étoile
Le DataMart est construit selon un schéma en étoile composé de :

### Dimensions
- **dim_bikes** : informations sur les vélos
- **dim_bikeshops** : magasins et localisations
- **dim_customers** : clients
- **dim_date** : calendrier

### Table de faits
- **fact_orders** : ventes par ligne de commande

La table de faits est partitionnée par année et par mois afin
d’optimiser les performances analytiques.

---

## Analyses réalisées
Le DataMart permet de répondre aux analyses suivantes :
- Analyse des ventes par produit et catégorie
- Analyse des ventes par magasin et par région
- Analyse du comportement client (montant total, fréquence)
- Analyse temporelle (mois, trimestre, année)
- Analyse de l’impact des remises et promotions

Les requêtes analytiques sont implémentées en Spark SQL
dans le fichier `analysis.py`.

---

## Observabilité et monitoring
Les jobs Spark exposent des métriques collectées par Prometheus
et visualisées dans Grafana.

Les dashboards Grafana permettent de suivre :
- la durée et le statut des jobs ETL,
- le volume de données traitées,
- le nombre de lignes rejetées,
- l’utilisation CPU et mémoire des exécutors Spark.

---

## Exécution du projet
1. Lancer les services Docker :
```bash
docker-compose up -d
