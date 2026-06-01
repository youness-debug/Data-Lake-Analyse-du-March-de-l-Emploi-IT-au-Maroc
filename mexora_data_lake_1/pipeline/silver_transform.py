"""
SILVER TRANSFORMATION
Cleans and standardizes raw offers from Bronze layer.
Output: typed, normalized Parquet format.
"""

import json
import logging
import pandas as pd
import glob
from pathlib import Path
from datetime import datetime
from typing import Dict, List, Any

from utils import (
    DataLakePaths, log_stage, standardize_city, parse_salary,
    standardize_contract_type, parse_experience, standardize_date_format,
    validate_date_coherence, save_parquet
)

logger = logging.getLogger(__name__)


def load_bronze_offers(paths: DataLakePaths) -> List[Dict]:
    """Load all Bronze JSON files and combine into single list."""
    log_stage("SILVER TRANSFORMATION: Loading Bronze files")
    
    all_offers = []
    bronze_files = list(paths.bronze.rglob("offres_raw.json"))
    
    logger.info(f"Found {len(bronze_files)} Bronze files")
    
    for filepath in sorted(bronze_files):
        try:
            with open(filepath, 'r', encoding='utf-8') as f:
                offers = json.load(f)
            all_offers.extend(offers)
            # Use filepath.parent.parent.name and filepath.parent.name for nicer logging
            logger.info(f"  Loaded {len(offers)} offers from {filepath.parent.parent.name}/{filepath.parent.name}")
        except Exception as e:
            logger.error(f"  Error loading {filepath}: {e}")
    
    logger.info(f"Total Bronze offers loaded: {len(all_offers)}")
    return all_offers


def transform_offers(offers: List[Dict]) -> pd.DataFrame:
    """
    Transform raw offers with all normalization rules.
    Returns: cleaned DataFrame with typed columns.
    """
    log_stage("SILVER TRANSFORMATION: Normalizing data")
    
    records = []
    errors = {'total': 0, 'skipped': 0, 'warnings': 0}
    
    for i, offer in enumerate(offers):
        try:
            # Core fields (preserved)
            record = {
                'id_offre': offer.get('id_offre'),
                'source': offer.get('source', '').lower(),
                'entreprise': offer.get('entreprise', '').strip(),
                'description': offer.get('description', ''),
            }
            
            # CITY STANDARDIZATION
            ville_raw = offer.get('ville')
            record['ville'] = standardize_city(ville_raw)
            if record['ville'] is None:
                logger.warning(f"  Offer {record['id_offre']}: Invalid city '{ville_raw}'")
                errors['warnings'] += 1
            
            # TITLE (preserved but trimmed)
            record['titre_poste'] = offer.get('titre_poste', '').strip()
            
            # SALARY PARSING
            salary_raw = offer.get('salaire_brut')
            sal_min, sal_max = parse_salary(salary_raw)
            record['salaire_min'] = sal_min
            record['salaire_max'] = sal_max
            if sal_min is None:
                logger.warning(f"  Offer {record['id_offre']}: Invalid salary '{salary_raw}'")
                errors['warnings'] += 1
            
            # CONTRACT TYPE STANDARDIZATION
            contract_raw = offer.get('type_contrat')
            record['type_contrat'] = standardize_contract_type(contract_raw)
            
            # EXPERIENCE PARSING
            exp_raw = offer.get('experience_requise')
            exp_min, exp_max = parse_experience(exp_raw)
            record['experience_min'] = exp_min
            record['experience_max'] = exp_max
            if exp_min is None:
                logger.warning(f"  Offer {record['id_offre']}: Invalid experience '{exp_raw}'")
                errors['warnings'] += 1
            
            # EDUCATION LEVEL
            record['niveau_etudes'] = offer.get('niveau_etudes', '').strip()
            
            # SECTOR
            record['secteur'] = offer.get('secteur', 'IT / Telecom').strip()
            
            # DATES
            pub_date_raw = offer.get('date_publication')
            exp_date_raw = offer.get('date_expiration')
            
            record['date_publication'] = standardize_date_format(pub_date_raw)
            record['date_expiration'] = standardize_date_format(exp_date_raw)
            record['year_month'] = pub_date_raw.split('-')[:2] if pub_date_raw else None
            
            # Validate date coherence
            if record['date_publication'] and record['date_expiration']:
                if not validate_date_coherence(record['date_publication'], record['date_expiration']):
                    logger.warning(f"  Offer {record['id_offre']}: Date incoherence (pub > exp)")
                    errors['warnings'] += 1
            
            # EMPLOYMENT DETAILS
            record['nb_postes'] = int(offer.get('nb_postes', 1))
            record['teletravail'] = offer.get('teletravail', 'Hybride').strip()
            
            # LANGUAGES
            langues = offer.get('langue_requise', [])
            if isinstance(langues, list):
                record['langue_requise'] = '|'.join(langues)
            else:
                record['langue_requise'] = str(langues)
            
            # RAW SKILLS (for NLP processing later)
            record['competences_brut'] = offer.get('competences_brut', '').strip()
            
            records.append(record)
        
        except Exception as e:
            logger.error(f"  Error transforming offer {i}: {e}")
            errors['errors'] = errors.get('errors', 0) + 1
    
    df = pd.DataFrame(records)
    
    # Type conversion
    df['id_offre'] = df['id_offre'].astype('string')
    df['source'] = df['source'].astype('category')
    df['ville'] = df['ville'].astype('string')
    df['titre_poste'] = df['titre_poste'].astype('string')
    df['entreprise'] = df['entreprise'].astype('string')
    df['salaire_min'] = pd.to_numeric(df['salaire_min'], errors='coerce')
    df['salaire_max'] = pd.to_numeric(df['salaire_max'], errors='coerce')
    df['type_contrat'] = df['type_contrat'].astype('category')
    df['experience_min'] = pd.to_numeric(df['experience_min'], errors='coerce')
    df['experience_max'] = pd.to_numeric(df['experience_max'], errors='coerce')
    df['teletravail'] = df['teletravail'].astype('category')
    
    logger.info(f"Transformed {len(df)} offers into typed DataFrame")
    logger.info(f"  Warnings: {errors['warnings']}")
    if errors.get('errors'):
        logger.warning(f"  Errors (skipped): {errors['errors']}")
    
    return df


def save_silver_clean(df: pd.DataFrame, paths: DataLakePaths) -> None:
    """Save cleaned offers to Silver layer as Parquet."""
    log_stage("SILVER TRANSFORMATION: Saving cleaned offers")
    
    save_parquet(df, paths.silver_clean_file(), compression="snappy")
    logger.info(f" Saved {len(df)} clean offers to SILVER")


def get_silver_statistics(df: pd.DataFrame) -> Dict[str, Any]:
    """Generate statistics about Silver layer."""
    log_stage("SILVER: Quality Statistics")
    
    stats = {
        'total_records': len(df),
        'columns': len(df.columns),
        'sources': df['source'].value_counts().to_dict(),
        'cities': df['ville'].value_counts(dropna=False).head(10).to_dict(),
        'contracts': df['type_contrat'].value_counts(dropna=False).to_dict(),
        'salary_coverage': (df['salaire_min'].notna().sum() / len(df) * 100),
        'experience_coverage': (df['experience_min'].notna().sum() / len(df) * 100),
        'date_range': {
            'start': df['date_publication'].min(),
            'end': df['date_publication'].max()
        }
    }
    
    logger.info(f"Records: {stats['total_records']}")
    logger.info(f"Sources: {stats['sources']}")
    logger.info(f"Cities (top): {list(stats['cities'].keys())}")
    logger.info(f"Salary coverage: {stats['salary_coverage']:.1f}%")
    logger.info(f"Experience coverage: {stats['experience_coverage']:.1f}%")
    
    return stats


def run_silver_transformation(paths: DataLakePaths = None):
    """
    Main entry point for Silver transformation.
    """
    try:
        if paths is None:
            paths = DataLakePaths()
        
        # Load Bronze offers
        offers = load_bronze_offers(paths)
        
        # Transform with normalization
        df = transform_offers(offers)
        
        # Save to Silver
        save_silver_clean(df, paths)
        
        # Statistics
        stats = get_silver_statistics(df)
        
        logger.info(f"\n SILVER TRANSFORMATION COMPLETE: {len(df)} cleaned offers saved")
        return df, stats
    
    except Exception as e:
        logger.error(f"Silver transformation failed: {e}")
        raise


if __name__ == "__main__":
    run_silver_transformation()
