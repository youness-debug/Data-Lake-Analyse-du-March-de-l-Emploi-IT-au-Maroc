# Rapport Technique et Metriques du Pipeline de Traitement
**Mexora RH Intelligence - Document de Synthese de l'Etape 2**

Ce rapport technique exhaustif detaille les regles de transformation, la volumetrie et la resolution des anomalies tout au long du parcours des donnees au sein du Data Lake Mexora.

---

## 1. Phase 1 : Ingestion vers la Zone Bronze (Raw Archive)

La premiere etape du pipeline consiste a extraire les donnees du fichier original fourni (donnees de scraping) et a les archiver de maniere immuable. Le choix de l'immuabilite garantit la possibilite de relancer les traitements Silver en cas de decouverte de bugs dans la logique de nettoyage.

### 1.1 Regles Appliquees
*   **Format de Stockage :** JSON (JavaScript Object Notation), preserve avec l'indentation pour assurer la lisibilite et prevenir toute alteration des champs complexes (listes, chaines libres).
*   **Logique de Partitionnement :** Le partitionnement est gere de maniere programmatique par les variables `source` et `annee_mois`. Le chemin genere est : `data_lake/bronze/<source>/<YYYY_MM>/offres_raw.json`.
*   **Gestion des Erreurs :** Les offres ne contenant pas de date de publication exploitable sont orientees vers un repertoire `date_inconnue` pour analyse ulterieure sans bloquer le pipeline.

### 1.2 Volumetrie et Metriques
*   **Etat Initial :** 1 seul fichier de 5 000 offres semi-structurees (Taille : ~4.5 MB).
*   **Etat Final :** 5 000 offres correctement parsees et divisees en 69 fichiers (partitions). Aucune ligne n'est supprimee a ce stade.

### 1.3 Resolution des Cas Limites (Edge Cases)
*   *Absence d'identifiant unique :* Certains enregistrements pouvaient presenter des identifiants vides ou manquants selon le scraper. Ces enregistrements sont conserves tels quels, la zone Bronze refusant toute alteration.

---

## 2. Phase 2 : Transformation vers la Zone Silver (Clean & Standardize)

Cette etape applique les regles de gestion metier definies par les analystes pour standardiser les variables categoriques et numeriques afin de permettre des jointures et des calculs statistiques fiables.

### 2.1 Regles de Nettoyage Detaillee
*   **Normalisation des Villes :** Utilisation d'un dictionnaire de mapping (ex: `{"casa": "Casablanca", "cassa": "Casablanca", "rbat": "Rabat"}`). Les villes inconnues conservent leur nom avec un formatage titre (Title Case).
*   **Normalisation des Contrats :** Unification des types de contrat grace a des mots-cles cibles. "Permanent" et "Contrat a duree indeterminee" convergent vers "CDI". "Freelance" et "Independent" convergent vers "Freelance".
*   **Traitement des Salaires :**
    *   *Filtrage :* Les chaines telles que "Selon profil" ou "Confidentiel" sont ignorees (remplacees par `null` et le boolean `salaire_connu = False`).
    *   *Extraction Regex :* Capture des montants numeriques via l'expression `\d+(?:\.\d+)?`.
    *   *Conversion de Devise :* Detection du mot-cle "EUR" ou du symbole "Euros". Si detecte, le montant est multiplie par le taux de change fixe de 10.8 MAD.
    *   *Ajustement des K (Milliers) :* Si la lettre "K" est accolee aux montants, multiplication par 1 000.
    *   *Resolution des Fourchettes :* Creation de `salaire_min` et `salaire_max`. Si la fourchette existe, `salaire_median` est calcule en faisant la moyenne des deux.
*   **Traitement de l'Experience :** Transformation des chaines (ex: "3 a 5 ans") en bornes numeriques `experience_min` et `experience_max`. Les termes relatifs ("Junior", "Debutants") sont assignes a l'intervalle 0-2 ans.

### 2.2 Volumetrie et Metriques
*   **Avant Traitement :** 5 000 lignes brutes en format texte depuis la zone Bronze.
*   **Apres Traitement :** 5 000 lignes structurees au format Parquet (`offres_clean.parquet`).
*   **Taux de Couverture :**
    *   Salaires extraits avec succes : ~93.7%
    *   Experience extraite avec succes : ~98.1%

### 2.3 Resolution des Cas Limites
*   *Salaires Aberrants :* Pour eviter que des valeurs extremes ne faussent les aggregats analytiques, un seuil d'ecretage a ete mis en place. Les salaires inferieurs a 3 000 MAD ou superieurs a 100 000 MAD sont consideres comme des erreurs de saisie et convertis en valeurs nulles.
*   *Incoherences Chronologiques :* Des dates de publication posterieures aux dates d'expiration ont ete reperees (erreurs probables du scraper original). Ces lignes declenchent un avertissement (Warning) dans les logs mais ne sont pas supprimees pour ne pas biaiser le comptage global des offres.

---

## 3. Phase 3 : Extraction NLP vers Silver (Competences)

La particularite de ce pipeline reside dans l'analyse de texte libre pour contourner le manque de fiabilite du champ `competences_brut`.

### 3.1 Algorithme d'Extraction
*   **Fusion des Sources :** Concaténation de `description` et `competences_brut` (mise en minuscules).
*   **Matching par Dictionnaire :** Iteration sur les 300 alias du dictionnaire de reference fourni (`referentiel_competences_it.json`).
*   **Regular Expressions (Regex) :** Utilisation de l'ancre de bordure de mot `\b` (Word Boundary) pour garantir que l'alias detecte est un mot isole (eviter la detection de la competence "C" au sein du mot "Casablanca" ou "React" dans "Reactor").
*   **Tri Heuristique :** Le dictionnaire est trie par la longueur des chaines en ordre decroissant. Cette approche garantit qu'un alias long comme "Node.js" est capture et retire avant l'alias court "Node", prevenant ainsi les doublons et les fausses attributions.

### 3.2 Volumetrie
*   **Nombre de passages :** 5 000 offres analysees.
*   **Resultat :** 1 fichier `competences.parquet` avec une moyenne de 6.9 competences pertinentes detectees par offre d'emploi. 100% des offres se voient attribuer soit une liste de competences, soit une valeur par defaut.

---

## 4. Phase 4 : Agregation vers la Zone Gold (DuckDB Analytics)

La derniere etape produit la valeur metier (Business Value) via des requetes SQL hautement optimisees, sans mobiliser d'infrastructure de base de donnees dediee.

### 4.1 Requetes et Fonctions SQL Utilisees
*   Le moteur DuckDB permet de lire directement les fichiers Parquet de la zone Silver grace a la syntaxe `read_parquet()`.
*   Les indicateurs de centralite (ex: `MEDIAN()`) sont calcules nativement pour eliminer la distorsion provoquee par les salaires extremes, par opposition a une simple moyenne (`AVG()`).
*   Les donnees non applicables (salaires non communiques) sont ignorees lors du calcul grace a la clause `FILTER (WHERE salaire_connu)`.
*   Utilisation des fonctions analytiques de fenetrage (Window Functions) telles que `RANK() OVER (PARTITION BY profil ORDER BY frequency DESC)` pour classer les competences et les entreprises par ville.

### 4.2 Tables Gold Generees
1.  **top_competences.parquet :** Agregation des occurences globales des technologies IT sur le marche.
2.  **salaires_par_profil.parquet :** Calcul des minimums, maximums, moyennes et medianes pour les differentes familles de metiers IT. Seules les cohortes de plus de 5 offres sont preservees pour la fiabilite.
3.  **offres_par_ville.parquet :** Decoupage geographique incluant la proportion d'offres en teletravail (remote percentage).
4.  **entreprises_recruteurs.parquet :** Classement de l'activite des entreprises (plus de 2 600 identifiees).
5.  **tendances_mensuelles.parquet :** Table de serie temporelle permettant le calcul du Month-over-Month (MoM) pour reperer les phases de ralentissement et de croissance des recrutements.
