"""
BRONZE INGESTION
Loads raw job offers and partitions them by source and month.
Preserves data exactly as-is (immutable archive).
"""

import json
import logging
from pathlib import Path
from collections import defaultdict
from datetime import datetime
from typing import Dict, List, Any

from utils import DataLakePaths, get_year_month_from_date, log_stage

logger = logging.getLogger(__name__)


def ingest_raw_offers(source_file: str) -> Dict[tuple, List[Dict]]:
    """
    Load raw offers and partition by (source, year_month).
    Returns: {(source, year_month): [offers]}
    """
    log_stage("BRONZE INGESTION: Loading raw offers")
    
    if not Path(source_file).exists():
        logger.error(f"Source file not found: {source_file}")
        raise FileNotFoundError(source_file)
    
    with open(source_file, 'r', encoding='utf-8') as f:
        offers = json.load(f)
    
    logger.info(f"Loaded {len(offers)} raw offers from {source_file}")
    
    # Partition by source and date
    partitions = defaultdict(list)
    
    for offer in offers:
        try:
            source = offer.get('source', 'unknown').lower()
            pub_date = offer.get('date_publication', '2024-01-01')
            year_month = get_year_month_from_date(pub_date)
            
            if not year_month:
                logger.warning(f"Could not extract year_month from {pub_date}, skipping offer {offer.get('id_offre')}")
                continue
            
            key = (source, year_month)
            partitions[key].append(offer)
        
        except Exception as e:
            logger.error(f"Error processing offer: {e}")
            continue
    
    logger.info(f"Partitioned into {len(partitions)} groups")
    return partitions


def save_bronze_partitions(partitions: Dict[tuple, List[Dict]], paths: DataLakePaths) -> int:
    """Save partitions to Bronze layer as JSON files."""
    log_stage("BRONZE INGESTION: Saving partitions")
    
    total_saved = 0
    
    for (source, year_month), offers in sorted(partitions.items()):
        filepath = paths.bronze_file(source, year_month)
        filepath.parent.mkdir(parents=True, exist_ok=True)
        
        # Save with pretty printing
        with open(filepath, 'w', encoding='utf-8') as f:
            json.dump(offers, f, indent=2, ensure_ascii=False)
        
        logger.info(f"Saved {len(offers):4d} offers → {filepath.name}")
        total_saved += len(offers)
    
    logger.info(f"Total offers saved to BRONZE: {total_saved}")
    return total_saved


def get_bronze_statistics(paths: DataLakePaths) -> Dict[str, Any]:
    """Generate statistics about Bronze layer."""
    import glob
    
    log_stage("BRONZE INGESTION: Statistics")
    
    stats = {
        'total_files': 0,
        'total_offers': 0,
        'sources': defaultdict(int),
        'months': defaultdict(int),
        'files': []
    }
    
    # Scan bronze directory
    for filepath in paths.bronze.rglob("offres_raw.json"):
        try:
            with open(filepath, 'r', encoding='utf-8') as f:
                offers = json.load(f)
            
            stats['total_files'] += 1
            stats['total_offers'] += len(offers)
            
            # Extract source and month from path: bronze/source/year_month/offres_raw.json
            month = filepath.parent.name
            source = filepath.parent.parent.name
            
            stats['sources'][source] += len(offers)
            stats['months'][month] += len(offers)
            
            stats['files'].append({
                'filename': f"{source}/{month}/{filepath.name}",
                'count': len(offers)
            })
        
        except Exception as e:
            logger.error(f"Error reading {filepath}: {e}")
    
    logger.info(f"Bronze layer contains:")
    logger.info(f"  - {stats['total_files']} files")
    logger.info(f"  - {stats['total_offers']} total offers")
    logger.info(f"  - Sources: {dict(stats['sources'])}")
    logger.info(f"  - Months: {sorted(stats['months'].keys())}")
    
    return stats


def run_bronze_ingestion(source_file: str = "data/raw_sources/offres_emploi_it_maroc.json"):
    """
    Main entry point for Bronze ingestion.
    """
    try:
        paths = DataLakePaths()
        
        # Load and partition raw offers
        partitions = ingest_raw_offers(source_file)
        
        # Save to Bronze layer
        total = save_bronze_partitions(partitions, paths)
        
        # Generate statistics
        stats = get_bronze_statistics(paths)
        
        logger.info(f"\n BRONZE INGESTION COMPLETE: {total} offers partitioned and archived")
        return stats
    
    except Exception as e:
        logger.error(f"Bronze ingestion failed: {e}")
        raise


if __name__ == "__main__":
    run_bronze_ingestion()
