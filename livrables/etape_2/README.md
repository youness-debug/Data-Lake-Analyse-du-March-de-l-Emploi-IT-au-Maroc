# Documentation Technique et Operationnelle du Projet Data Lake RH - Mexora

Ce depot contient l'ensemble du code source, des scripts d'orchestration, des documentations d'architecture et des rapports analytiques pour le projet Data Lake RH de Mexora. L'objectif strategique de ce projet est de concevoir, deployer et exploiter une architecture Data Lake (organisee selon le pattern Bronze, Silver, Gold) permettant au departement des Ressources Humaines de Mexora d'analyser en profondeur le marche de l'emploi IT au Maroc afin d'optimiser et d'orienter ses futurs recrutements strategiques.

---

## 1. Contexte et Objectifs du Projet

L'entreprise Mexora connait une croissance fulgurante de ses activites. Pour soutenir cette expansion rapide de sa marketplace, la direction generale a valide le recrutement de cinq nouveaux profils hautement specialises dans le domaine de la donnees (deux Data Engineers, deux Data Analysts, un Data Scientist). Afin de formuler des offres salariales attractives, de cibler les bons bassins d'emploi et de se positionner efficacement face a une concurrence feroce sur le marche marocain, le Directeur des Ressources Humaines a mandate l'equipe technique pour recueillir, structurer et analyser les donnees du marche.

Les donnees sources sont constituees de 5 000 offres d'emploi dans le secteur de l'IT, extraites des principales plateformes de recrutement operant au Maroc (notamment Rekrute, MarocAnnonce, et LinkedIn). Ces donnees brutes etant semi-structurees, incompletes et fortement bruitees, le present pipeline de donnees a ete developpe sur mesure pour accomplir les taches suivantes :
*   Nettoyer et normaliser les donnees brutes.
*   Extraire des mots-cles specifiques (les competences techniques) en utilisant des techniques de Traitement du Langage Naturel (NLP).
*   Produire des agregats statistiques et metier exploitables immediatement par les decideurs de l'entreprise.

---

## 2. Architecture Technique (Medallion Architecture)

L'architecture implementee repose strictement sur le modele "Medallion", qui garantit une separation nette des donnees selon leur niveau de qualite, de fiabilite et de transformation.

### 2.1. Zone Bronze (Ingestion et Archivage Brut)
*   **Objectif :** Archiver de maniere perenne les donnees brutes telles qu'elles ont ete collectees a l'origine. Cette zone agit comme la source unique de verite du projet (Single Source of Truth) et est strictement immuable (Schema-on-read).
*   **Format de Stockage :** JSON (JavaScript Object Notation). Ce format est ideal pour stocker les donnees extraites via scraping, car il preserve les structures hierarchiques imbriquees (telles que les listes de competences brutes ou les meta-donnees complexes) sans imposer de contraintes de schema rigides des l'ingestion.
*   **Strategie de Partitionnement :** Les fichiers sont dynamiquement partitionnes selon deux axes principaux : la source de l'offre (ex: linkedin, rekrute) et l'annee-mois de publication (ex: 2024_01).

### 2.2. Zone Silver (Nettoyage, Qualite et Standardisation)
*   **Objectif :** Filtrer, nettoyer, typer et normaliser les donnees pour les rendre parfaitement exploitables par les analystes. C'est le coeur du pipeline de transformation.
*   **Format de Stockage :** Parquet. Ce format oriente colonne offre d'excellentes performances de lecture, un taux de compression eleve (Snappy) et garantit le typage fort des donnees (entiers, dates, chaines de caracteres).
*   **Traitements specifiques implementes :**
    *   **silver_transform.py :** Ce module prend en charge la standardisation orthographique des villes, la conversion automatique des salaires exprimes en Euros vers le Dirham Marocain (MAD), le calcul precis des moyennes pour les fourchettes salariales, et le parsing complexe des exigences en annees d'experience.
    *   **silver_nlp.py :** Ce module est charge de l'extraction des competences depuis le texte libre (principalement le champ de description des offres). Il s'appuie sur un referentiel externe preetabli et des algorithmes de correspondance Regex (incluant les word boundaries) pour eviter les faux positifs.
*   **Strategie de Partitionnement :** Les donnees de la zone Silver sont partitionnees par ville et par mois pour optimiser les requetes analytiques ulterieures.

### 2.3. Zone Gold (Agregation Analytique et Indicateurs de Performance)
*   **Objectif :** Creer les tables d'analyse finales (les KPIs, les aggregats metier) entierement pretes a etre consommees par les outils de Business Intelligence, les Dashboards ou les rapports automatises.
*   **Format de Stockage :** Parquet.
*   **Technologie Sous-jacente :** DuckDB. Afin de garantir des performances maximales sans le cout de maintenance d'une base de donnees traditionnelle, le moteur OLAP DuckDB a ete integre. Il lit directement les fichiers Parquet de la zone Silver pour executer des requetes SQL hautement performantes impliquant des fonctions de fenetrage complexes et des jointures avancees.

---

## 3. Structure Detaille des Repertoires du Projet

```text
mexora_rh_lake/
├── data/                        # Repertoire source pour les donnees initiales (a ne pas commiter dans sa version complete)
│   ├── raw_sources/             # Fichiers JSON originaux issus des scrapers
│   └── references/              # Dictionnaire de reference: referentiel_competences_it.json
├── data_lake/                   # Repertoire racine genere de maniere automatisee par le pipeline
│   ├── bronze/                  # Archive JSON immuable partitionnee
│   ├── silver/                  # Fichiers Parquet nettoyes, types et annotes (NLP)
│   └── gold/                    # Tables analytiques finales agregees
├── pipeline/                    # Code source des scripts ETL (Extract, Transform, Load)
│   ├── bronze_ingestion.py      # Module assurant l'ingestion vers la zone Bronze
│   ├── silver_transform.py      # Module executant la standardisation pour la zone Silver
│   ├── silver_nlp.py            # Module executant l'extraction de competences (NLP)
│   ├── gold_aggregation.py      # Module executant les requetes DuckDB pour la zone Gold
│   └── utils.py                 # Fichier regroupant les fonctions utilitaires et la gestion des chemins
├── analysis/                    # Code source des scripts dedies a l'analyse finale
│   └── analyse_marche.py        # Module generant les rapports CSV a partir de la zone Gold
├── reports/                     # Dossier de destination pour les exports CSV, rapports Markdown et PDF
├── notebooks/                   # Repertoire contenant les Jupyter Notebooks pour la visualisation interactive
├── latex/                       # Repertoire contenant le code source LaTeX pour les documents PDF
├── main.py                      # Point d'entree principal et orchestrateur global du pipeline
├── rapport_pipeline.md          # Rapport technique detaille des traitements effectues
├── remove_emojis.py             # Script utilitaire de nettoyage du code
├── generate_diagram.py          # Script de generation d'architecture as-code
├── generate_notebook.py         # Script automatisant la generation du notebook d'analyse
└── requirements.txt             # Fichier listant les dependances Python necessaires au projet
```

---

## 4. Instructions Completes d'Installation et d'Execution

### 4.1. Pre-requis Systemes
*   Assurez-vous de disposer d'une version de Python 3.9 ou d'une version superieure installee sur votre systeme.
*   L'utilisation d'un environnement virtuel Python (`venv`) est fortement recommandee pour encapsuler les dependances et eviter tout conflit avec votre systeme global.

### 4.2. Procedure d'Installation Initiale
1.  Clonez ce repertoire sur votre machine locale via Git ou telechargez l'archive.
2.  Dans le repertoire racine du projet, creez et activez un environnement virtuel propre :
    ```bash
    # Creation de l'environnement virtuel
    python3 -m venv .venv

    # Activation sur un systeme Linux ou macOS
    source .venv/bin/activate

    # Activation sur un systeme Windows (Command Prompt)
    .venv\Scripts\activate
    ```
3.  Installez l'ensemble des dependances listees dans le fichier `requirements.txt` :
    ```bash
    pip install -r requirements.txt
    ```

### 4.3. Execution et Orchestration du Pipeline
Le point d'entree unique et centralise de l'application est le fichier `main.py`. L'orchestrateur est concu pour permettre l'execution de la totalite du pipeline ou de cibler une zone particuliere via le parametre argument `--mode`.

Pour executer le pipeline de maniere integrale et continue (couvrant le cycle complet, de la zone Bronze jusqu'a la generation des analyses) :
```bash
python main.py --mode full
```

Dans le cadre de operations de developpement ou de debogage specifique a une couche particuliere, vous pouvez isoler l'execution en modifiant le parametre `--mode` :
*   Ingestion exclusive des donnees brutes : `python main.py --mode bronze`
*   Transformation et normalisation exclusives : `python main.py --mode silver`
*   Agregation analytique exclusive : `python main.py --mode gold`
*   Generation exclusive des rapports d'analyse : `python main.py --mode analysis`

---

## 5. Exploitation Metier des Resultats

Une fois l'execution du pipeline terminee avec succes, l'ensemble de la chaine de valeur de la donnee est exploitable par les utilisateurs finaux :

*   **Rapports Tabulaires :** Les rapports finaux consolidant l'etat du marche sont automatiquement exportes sous forme de fichiers CSV directement lisibles dans Excel et localises dans le dossier `reports/`.
*   **Exploration Interactive :** Un Notebook analytique generant des graphiques interactifs (via les bibliotheques Matplotlib et Seaborn) est genere dans le dossier `notebooks/`. Vous pouvez demarrer l'interface Jupyter pour l'exploiter visuellement :
    ```bash
    jupyter notebook notebooks/analyse_marche_it_maroc.ipynb
    ```
*   **Outils Decisionnels :** Les fichiers de haute performance (Parquet) presents dans la zone `data_lake/gold/` sont destines a etre connectes directement et de maniere native a un outil de Dashboarding ou de Business Intelligence (comme Microsoft Power BI ou Metabase) supportant l'integration de fichiers Parquet locaux.
