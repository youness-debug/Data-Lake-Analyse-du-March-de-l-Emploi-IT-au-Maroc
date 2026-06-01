"""
SILVER NLP
Extracts competencies from job descriptions using regex patterns and referentiel.
Output: skill extraction results in Parquet format.
"""

import re
import logging
import pandas as pd
from typing import List, Dict, Set, Any
from collections import Counter

from utils import DataLakePaths, log_stage, load_parquet, load_referentiel, save_parquet

logger = logging.getLogger(__name__)


class SkillExtractor:
    """Extracts skills from text using regex patterns and referentiel matching."""
    
    def __init__(self, referentiel: Dict):
        """Initialize with referentiel dictionary."""
        self.referentiel = referentiel
        self._build_skill_mappings()
    
    def _build_skill_mappings(self):
        """Build mappings: skill_alias → canonical_skill and canonical_skill → family."""
        self.alias_to_skill = {}
        self.skill_to_family = {}
        
        for famille, skills in self.referentiel['familles'].items():
            for skill_key, aliases in skills.items():
                self.skill_to_family[skill_key] = famille
                
                # Map all aliases to canonical skill
                for alias in aliases:
                    self.alias_to_skill[alias.lower()] = skill_key
    
    def extract_skills(self, text: str) -> List[str]:
        """
        Extract skills from text using regex matching against referentiel.
        Returns: list of canonical skill names.
        """
        if not text or pd.isna(text):
            return []
        
        text = str(text).lower()
        found_skills = set()
        
        # Look for each alias in the referentiel
        for alias, skill_key in self.alias_to_skill.items():
            # Use word boundaries for more accurate matching
            pattern = r'\b' + re.escape(alias) + r'\b'
            if re.search(pattern, text):
                found_skills.add(skill_key)
        
        return sorted(list(found_skills))
    
    def extract_from_offer(self, offer_row: pd.Series) -> Dict[str, Any]:
        """
        Extract skills from job offer (description + raw competences).
        """
        # Combine description and raw competences
        combined_text = f"{offer_row.get('description', '')} {offer_row.get('competences_brut', '')}"
        
        # Extract skills
        skills = self.extract_skills(combined_text)
        
        # Map to families
        families = set(self.skill_to_family.get(skill) for skill in skills)
        
        return {
            'id_offre': offer_row['id_offre'],
            'competences_extraites': '|'.join(skills),
            'nb_competences': len(skills),
            'familles': '|'.join(sorted([f for f in families if f])),
            'text_length': len(combined_text)
        }


def extract_all_skills(df: pd.DataFrame, referentiel: Dict) -> pd.DataFrame:
    """
    Extract skills from all offers.
    Returns: DataFrame with extracted competencies.
    """
    log_stage("SILVER NLP: Extracting competencies")
    
    extractor = SkillExtractor(referentiel)
    
    results = []
    extraction_stats = {
        'total': len(df),
        'with_skills': 0,
        'without_skills': 0,
        'avg_skills_per_offer': 0
    }
    
    for idx, row in df.iterrows():
        try:
            result = extractor.extract_from_offer(row)
            results.append(result)
            
            if result['nb_competences'] > 0:
                extraction_stats['with_skills'] += 1
            else:
                extraction_stats['without_skills'] += 1
            
            if (idx + 1) % 500 == 0:
                logger.info(f"  Processed {idx + 1}/{len(df)} offers...")
        
        except Exception as e:
            logger.warning(f"  Error extracting skills for offer {row.get('id_offre')}: {e}")
    
    df_skills = pd.DataFrame(results)
    
    if len(df_skills) > 0:
        extraction_stats['avg_skills_per_offer'] = (
            df_skills['nb_competences'].sum() / len(df_skills)
        )
    
    logger.info(f"Extracted competencies:")
    logger.info(f"  Offers with skills: {extraction_stats['with_skills']}")
    logger.info(f"  Offers without skills: {extraction_stats['without_skills']}")
    logger.info(f"  Avg skills per offer: {extraction_stats['avg_skills_per_offer']:.1f}")
    
    return df_skills, extraction_stats


def enrich_with_skills(df_clean: pd.DataFrame, df_skills: pd.DataFrame) -> pd.DataFrame:
    """
    Enrich clean offers with extracted skills.
    """
    log_stage("SILVER NLP: Enriching offers with skills")
    
    df_enriched = df_clean.copy()
    
    # Merge skills
    df_enriched = df_enriched.merge(
        df_skills[['id_offre', 'competences_extraites', 'nb_competences', 'familles']],
        on='id_offre',
        how='left'
    )
    
    logger.info(f"Enriched {len(df_enriched)} offers with skill extraction results")
    
    return df_enriched


def get_frequently_extracted_skills(df_skills: pd.DataFrame, top_n: int = 30) -> Dict[str, int]:
    """Get most frequently extracted skills."""
    log_stage("SILVER NLP: Top extracted skills")
    
    all_skills = []
    for skills_str in df_skills['competences_extraites']:
        if pd.notna(skills_str) and skills_str:
            skills = skills_str.split('|')
            all_skills.extend(skills)
    
    skill_counts = Counter(all_skills)
    top_skills = dict(skill_counts.most_common(top_n))
    
    logger.info(f"Top {len(top_skills)} extracted skills:")
    for skill, count in list(top_skills.items())[:10]:
        logger.info(f"  - {skill}: {count} offers")
    
    return top_skills


def run_silver_nlp(paths: DataLakePaths = None):
    """
    Main entry point for Silver NLP processing.
    """
    try:
        if paths is None:
            paths = DataLakePaths()
        
        # Load clean offers from Silver
        df_clean = load_parquet(paths.silver_clean_file())
        logger.info(f"Loaded {len(df_clean)} clean offers from SILVER")
        
        # Load referentiel
        referentiel = load_referentiel()
        logger.info(f"Loaded referentiel with {len(referentiel['familles'])} families")
        
        # Extract skills
        df_skills, stats = extract_all_skills(df_clean, referentiel)
        
        # Save skill extraction results
        log_stage("SILVER NLP: Saving skill extraction")
        save_parquet(df_skills, paths.silver_skills_file(), compression="snappy")
        logger.info(f" Saved skill extraction to SILVER")
        
        # Get top skills
        top_skills = get_frequently_extracted_skills(df_skills)
        
        logger.info(f"\n SILVER NLP COMPLETE: Skills extracted from {len(df_skills)} offers")
        return df_skills, stats, top_skills
    
    except Exception as e:
        logger.error(f"Silver NLP processing failed: {e}")
        raise


if __name__ == "__main__":
    run_silver_nlp()
