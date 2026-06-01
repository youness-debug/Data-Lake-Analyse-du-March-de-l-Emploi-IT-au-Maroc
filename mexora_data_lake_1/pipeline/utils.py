"""
Shared utilities for the data lake pipeline.
"""

import logging
import json
from pathlib import Path
from datetime import datetime
from typing import Dict, List, Any, Optional, Tuple
import pandas as pd
import pyarrow.parquet as pq

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


class DataLakePaths:
    """Manages paths for the data lake structure."""
    
    def __init__(self, root_dir: str = "data_lake"):
        self.root = Path(root_dir)
        self.bronze = self.root / "bronze"
        self.silver = self.root / "silver"
        self.gold = self.root / "gold"
        
        # Create directories if they don't exist
        for path in [self.bronze, self.silver, self.gold]:
            path.mkdir(parents=True, exist_ok=True)
    
    def bronze_file(self, source: str, year_month: str) -> Path:
        """Generate bronze file path: bronze/source/year_month/offres_raw.json"""
        return self.bronze / source / year_month / "offres_raw.json"
    
    def silver_clean_file(self) -> Path:
        """Silver cleaned offers file."""
        return self.silver / "offres_clean" / "offres_clean.parquet"
    
    def silver_skills_file(self) -> Path:
        """Silver extracted skills file."""
        return self.silver / "competences_extraites" / "competences.parquet"
    
    def gold_skills_file(self) -> Path:
        """Gold: top competencies."""
        return self.gold / "top_competences.parquet"
    
    def gold_salaries_file(self) -> Path:
        """Gold: salaries by profile."""
        return self.gold / "salaires_par_profil.parquet"
    
    def gold_cities_file(self) -> Path:
        """Gold: offers by city."""
        return self.gold / "offres_par_ville.parquet"
    
    def gold_recruiters_file(self) -> Path:
        """Gold: recruiter companies."""
        return self.gold / "entreprises_recruteurs.parquet"
    
    def gold_trends_file(self) -> Path:
        """Gold: monthly trends."""
        return self.gold / "tendances_mensuelles.parquet"


def load_referentiel(referentiel_path: str = "data/references/referentiel_competences_it.json") -> Dict[str, Any]:
    """Load the skills reference dictionary."""
    try:
        with open(referentiel_path, 'r', encoding='utf-8') as f:
            return json.load(f)
    except FileNotFoundError:
        logger.error(f"Referentiel not found at {referentiel_path}")
        raise


def get_year_month_from_date(date_str: str) -> str:
    """Extract YYYY_MM from date string (YYYY-MM-DD format)."""
    try:
        date_obj = datetime.strptime(date_str, "%Y-%m-%d")
        return date_obj.strftime("%Y_%m")
    except Exception as e:
        logger.warning(f"Failed to parse date {date_str}: {e}")
        return None


def standardize_city(city: str) -> str:
    """Standardize city names."""
    if not city or pd.isna(city):
        return None
    
    city = str(city).strip().lower()
    
    # City mapping: inconsistent → standardized
    city_map = {
        "casa": "Casablanca",
        "casablanca": "Casablanca",
        "cassa": "Casablanca",
        "casa blanca": "Casablanca",
        
        "rabat": "Rabat",
        "rbat": "Rabat",
        
        "tanger": "Tanger",
        "tangier": "Tanger",
        "tanja": "Tanger",
        
        "marrakech": "Marrakech",
        "marrakesh": "Marrakech",
        
        "agadir": "Agadir",
        "agdir": "Agadir",
        
        "fès": "Fès",
        "fes": "Fès",
        "fez": "Fès",
        
        "kénitra": "Kénitra",
        "kenitra": "Kénitra",
        
        "meknès": "Meknès",
        "meknes": "Meknès",
    }
    
    return city_map.get(city, city.title())


def parse_salary(salary_str: str) -> Tuple[Optional[float], Optional[float]]:
    """Parse salary range from various formats."""
    if not salary_str or pd.isna(salary_str):
        return None, None
    
    salary_str = str(salary_str).strip().lower()
    
    # Skip non-numeric indicators
    if any(x in salary_str for x in ["selon profil", "confidentiel", "negotiable", "négociable"]):
        return None, None
    
    try:
        # Remove 'mad', 'k', whitespace
        cleaned = salary_str.replace("mad", "").replace("k", "000").replace(" ", "")
        
        # Split on dash or hyphen
        if "-" in cleaned:
            parts = cleaned.split("-")
            if len(parts) == 2:
                min_sal = float(parts[0])
                max_sal = float(parts[1])
                return min_sal, max_sal
        
        # Single value
        single = float(cleaned)
        return single, single
    
    except Exception as e:
        logger.warning(f"Failed to parse salary '{salary_str}': {e}")
        return None, None


def standardize_contract_type(contract: str) -> str:
    """Standardize contract type."""
    if not contract or pd.isna(contract):
        return None
    
    contract = str(contract).strip().lower()
    
    contract_map = {
        "cdi": "CDI",
        "contrat à durée indéterminée": "CDI",
        "permanent": "CDI",
        "indefinite": "CDI",
        
        "cdd": "CDD",
        "contrat à durée déterminée": "CDD",
        "fixed term": "CDD",
        "temporary": "CDD",
        
        "freelance": "Freelance",
        "independent": "Freelance",
        
        "stage": "Stage",
        "internship": "Stage",
        "apprenticeship": "Apprentissage",
    }
    
    # Check for exact matches first
    if contract in contract_map:
        return contract_map[contract]
    
    # Check for partial matches
    for key, value in contract_map.items():
        if key in contract:
            return value
    
    return contract.upper()


def parse_experience(exp_str: str) -> Tuple[Optional[int], Optional[int]]:
    """Parse experience range from various formats."""
    if not exp_str or pd.isna(exp_str):
        return None, None
    
    exp_str = str(exp_str).strip().lower()
    
    # Special cases
    if "débutant" in exp_str or "junior" in exp_str or "no experience" in exp_str:
        return 0, 1
    if "senior" in exp_str:
        return 5, None
    
    try:
        import re
        # Extract numbers
        numbers = re.findall(r'\d+', exp_str)
        
        if len(numbers) >= 2:
            return int(numbers[0]), int(numbers[1])
        elif len(numbers) == 1:
            # Handle "min X ans" or just "X ans"
            if "min" in exp_str or "minimum" in exp_str:
                return int(numbers[0]), None
            else:
                # Assume it's a centered value
                return int(numbers[0]), int(numbers[0]) + 2
    
    except Exception as e:
        logger.warning(f"Failed to parse experience '{exp_str}': {e}")
    
    return None, None


def standardize_date_format(date_str: str) -> str:
    """Ensure date is in YYYY-MM-DD format."""
    if not date_str or pd.isna(date_str):
        return None
    
    date_str = str(date_str).strip()
    
    # Try common formats
    formats = ["%Y-%m-%d", "%d-%m-%Y", "%d/%m/%Y", "%Y/%m/%d"]
    
    for fmt in formats:
        try:
            date_obj = datetime.strptime(date_str, fmt)
            return date_obj.strftime("%Y-%m-%d")
        except:
            continue
    
    logger.warning(f"Could not parse date '{date_str}'")
    return date_str


def validate_date_coherence(pub_date: str, exp_date: str) -> bool:
    """Check if publication date <= expiration date."""
    try:
        pub = datetime.strptime(pub_date, "%Y-%m-%d")
        exp = datetime.strptime(exp_date, "%Y-%m-%d")
        return pub <= exp
    except:
        return True  # Accept if we can't parse


def save_parquet(df: pd.DataFrame, filepath: Path, compression: str = "snappy") -> None:
    """Save DataFrame to Parquet with compression."""
    filepath.parent.mkdir(parents=True, exist_ok=True)
    df.to_parquet(filepath, compression=compression, index=False)
    logger.info(f"Saved {len(df)} rows to {filepath}")


def load_parquet(filepath: Path) -> pd.DataFrame:
    """Load Parquet file."""
    df = pd.read_parquet(filepath)
    logger.info(f"Loaded {len(df)} rows from {filepath}")
    return df


def log_stage(stage_name: str):
    """Log pipeline stage marker."""
    logger.info("=" * 70)
    logger.info(f"  {stage_name}")
    logger.info("=" * 70)
