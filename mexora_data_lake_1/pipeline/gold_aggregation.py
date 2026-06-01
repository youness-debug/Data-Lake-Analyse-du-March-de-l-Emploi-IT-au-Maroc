"""
GOLD AGGREGATION
Creates analytical tables and KPIs from Silver layer.
Output: 5 Parquet files with aggregated insights.
"""

import logging
import pandas as pd
import numpy as np
import re
from typing import Dict, Any
from collections import Counter

from utils import DataLakePaths, log_stage, load_parquet, save_parquet

logger = logging.getLogger(__name__)


def aggregate_top_competences(df_skills: pd.DataFrame, df_clean: pd.DataFrame, top_n: int = 50) -> pd.DataFrame:
    """
    Create top competencies table with statistics.
    """
    log_stage("GOLD: Aggregating top competencies")
    
    # Extract all skills with their frequencies
    all_skills = []
    for skills_str in df_skills['competences_extraites']:
        if pd.notna(skills_str) and skills_str:
            skills = skills_str.split('|')
            all_skills.extend(skills)
    
    skill_counter = Counter(all_skills)
    
    # Create aggregation
    records = []
    for skill, count in skill_counter.most_common(top_n):
        # Find offers with this skill
        offers_with_skill = df_skills[
            df_skills['competences_extraites'].str.contains(f'(^|\\|){re.escape(skill)}(\\||$)', regex=True, na=False)
        ]['id_offre'].tolist()
        
        # Get salary stats for offers with this skill
        offers_with_skill_data = df_clean[df_clean['id_offre'].isin(offers_with_skill)]
        
        salaries = offers_with_skill_data[
            (offers_with_skill_data['salaire_min'].notna()) & 
            (offers_with_skill_data['salaire_max'].notna())
        ]
        
        avg_salary = None
        min_salary = None
        max_salary = None
        if len(salaries) > 0:
            avg_salary = salaries[['salaire_min', 'salaire_max']].mean(axis=1).mean()
            min_salary = salaries['salaire_min'].min()
            max_salary = salaries['salaire_max'].max()
        
        records.append({
            'competence': skill,
            'frequency': count,
            'nb_offers': len(offers_with_skill),
            'avg_salary': avg_salary,
            'min_salary': min_salary,
            'max_salary': max_salary,
            'salary_count': len(salaries),
            'rank': len(records) + 1
        })
    
    df_skills_gold = pd.DataFrame(records)
    df_skills_gold = df_skills_gold.sort_values('frequency', ascending=False)
    
    logger.info(f"Top {len(df_skills_gold)} competencies aggregated")
    logger.info(f"  Most common: {df_skills_gold.iloc[0]['competence']} ({df_skills_gold.iloc[0]['frequency']} offers)")
    
    return df_skills_gold


def aggregate_salaries_by_profile(df_clean: pd.DataFrame) -> pd.DataFrame:
    """
    Aggregate salaries by job title/profile.
    """
    log_stage("GOLD: Aggregating salaries by profile")
    
    # Group by normalized title
    grouped = df_clean[
        (df_clean['salaire_min'].notna()) & 
        (df_clean['salaire_max'].notna())
    ].groupby('titre_poste').agg({
        'salaire_min': ['min', 'mean', 'median', 'max', 'count'],
        'salaire_max': ['min', 'mean', 'median', 'max'],
        'id_offre': 'count'
    }).reset_index()
    
    # Flatten column names
    grouped.columns = [
        'titre_poste', 'sal_min_min', 'sal_min_mean', 'sal_min_median', 'sal_min_max', 'sal_count',
        'sal_max_min', 'sal_max_mean', 'sal_max_median', 'sal_max_max', 'total_offers'
    ]
    
    # Add experience expectation count
    grouped = grouped.merge(
        df_clean[df_clean['experience_min'].notna()].groupby('titre_poste').agg({
            'experience_min': 'mean'
        }).rename(columns={'experience_min': 'avg_exp_required'}),
        on='titre_poste',
        how='left'
    )
    
    # Sort by frequency
    grouped = grouped.sort_values('sal_count', ascending=False)
    
    logger.info(f"Aggregated {len(grouped)} job titles by salary")
    logger.info(f"  Median title salary: {grouped['sal_min_median'].median():.0f} MAD")
    
    return grouped


def aggregate_offers_by_city(df_clean: pd.DataFrame) -> pd.DataFrame:
    """
    Aggregate offers by city with statistics.
    """
    log_stage("GOLD: Aggregating offers by city")
    
    grouped = df_clean.groupby('ville').agg({
        'id_offre': 'count',
        'entreprise': 'nunique',
        'salaire_min': 'mean',
        'salaire_max': 'mean',
        'experience_min': 'mean',
        'teletravail': lambda x: (x == 'Télétravail total').sum()
    }).reset_index()
    
    grouped.columns = [
        'ville', 'nb_offers', 'nb_companies', 'avg_salary_min', 'avg_salary_max', 
        'avg_experience', 'nb_remote_offers'
    ]
    
    # Calculate remote percentage
    grouped['remote_percentage'] = (grouped['nb_remote_offers'] / grouped['nb_offers'] * 100).round(1)
    
    # Sort by offers
    grouped = grouped.sort_values('nb_offers', ascending=False)
    
    logger.info(f"Aggregated {len(grouped)} cities")
    logger.info(f"  Top city: {grouped.iloc[0]['ville']} ({grouped.iloc[0]['nb_offers']} offers)")
    
    return grouped


def aggregate_recruiters(df_clean: pd.DataFrame) -> pd.DataFrame:
    """
    Aggregate companies with recruitment activity.
    """
    log_stage("GOLD: Aggregating recruiter companies")
    
    grouped = df_clean.groupby('entreprise').agg({
        'id_offre': 'count',
        'ville': 'first',
        'salaire_min': 'mean',
        'salaire_max': 'mean',
        'source': lambda x: '|'.join(x.unique()),
        'date_publication': ['min', 'max']
    }).reset_index()
    
    # Flatten columns
    grouped.columns = [
        'entreprise', 'nb_offers', 'ville', 'avg_salary_min', 'avg_salary_max',
        'sources', 'first_offer', 'last_offer'
    ]
    
    # Sort by activity
    grouped = grouped.sort_values('nb_offers', ascending=False)
    
    logger.info(f"Aggregated {len(grouped)} companies")
    logger.info(f"  Top recruiter: {grouped.iloc[0]['entreprise']} ({grouped.iloc[0]['nb_offers']} offers)")
    
    return grouped


def aggregate_monthly_trends(df_clean: pd.DataFrame) -> pd.DataFrame:
    """
    Aggregate monthly trends in job market.
    """
    log_stage("GOLD: Aggregating monthly trends")
    
    # Extract year_month from date_publication
    df_clean['year_month'] = pd.to_datetime(df_clean['date_publication']).dt.to_period('M')
    
    grouped = df_clean.groupby('year_month').agg({
        'id_offre': 'count',
        'entreprise': 'nunique',
        'salaire_min': 'mean',
        'experience_min': 'mean',
        'source': lambda x: x.value_counts().index[0] if len(x) > 0 else None
    }).reset_index()
    
    grouped.columns = [
        'year_month', 'nb_new_offers', 'nb_companies', 'avg_salary', 'avg_experience', 'dominant_source'
    ]
    
    # Convert period to string for storage
    grouped['year_month'] = grouped['year_month'].astype(str)
    
    # Calculate month-over-month change
    grouped['offers_mom_change'] = grouped['nb_new_offers'].pct_change() * 100
    
    logger.info(f"Aggregated {len(grouped)} months")
    logger.info(f"  Date range: {grouped['year_month'].min()} to {grouped['year_month'].max()}")
    
    return grouped


def save_gold_tables(
    df_skills: pd.DataFrame,
    df_salaries: pd.DataFrame,
    df_cities: pd.DataFrame,
    df_recruiters: pd.DataFrame,
    df_trends: pd.DataFrame,
    paths: DataLakePaths
) -> None:
    """Save all GOLD aggregations to Parquet."""
    log_stage("GOLD: Saving aggregations")
    
    tables = [
        ('top_competences', df_skills, paths.gold_skills_file()),
        ('salaires_par_profil', df_salaries, paths.gold_salaries_file()),
        ('offres_par_ville', df_cities, paths.gold_cities_file()),
        ('entreprises_recruteurs', df_recruiters, paths.gold_recruiters_file()),
        ('tendances_mensuelles', df_trends, paths.gold_trends_file()),
    ]
    
    for name, df, filepath in tables:
        save_parquet(df, filepath, compression="snappy")
        logger.info(f"  {name}: {len(df)} rows")


def get_gold_summary(
    df_skills: pd.DataFrame,
    df_salaries: pd.DataFrame,
    df_cities: pd.DataFrame,
    df_recruiters: pd.DataFrame,
    df_trends: pd.DataFrame
) -> Dict[str, Any]:
    """Generate summary of GOLD layer."""
    log_stage("GOLD: Summary Statistics")
    
    summary = {
        'top_skills': df_skills.head(10)[['competence', 'frequency']].to_dict('records'),
        'top_salaries': df_salaries.head(5)[['titre_poste', 'sal_min_median', 'sal_count']].to_dict('records'),
        'top_cities': df_cities.head(5)[['ville', 'nb_offers', 'avg_salary_min']].to_dict('records'),
        'top_recruiters': df_recruiters.head(5)[['entreprise', 'nb_offers', 'ville']].to_dict('records'),
        'total_unique_skills': len(df_skills),
        'total_profiles': len(df_salaries),
        'total_cities': len(df_cities),
        'total_recruiters': len(df_recruiters),
        'period_months': len(df_trends)
    }
    
    logger.info(f"Summary:")
    logger.info(f"  - Top skills in market: {', '.join([s['competence'] for s in summary['top_skills'][:3]])}")
    logger.info(f"  - Unique job profiles: {summary['total_profiles']}")
    logger.info(f"  - Active cities: {summary['total_cities']}")
    logger.info(f"  - Top recruiter: {summary['top_recruiters'][0]['entreprise']}")
    
    return summary


def run_gold_aggregation(paths: DataLakePaths = None):
    """
    Main entry point for Gold aggregation.
    """
    try:
        if paths is None:
            paths = DataLakePaths()
        
        # Load Silver data
        df_clean = load_parquet(paths.silver_clean_file())
        df_skills = load_parquet(paths.silver_skills_file())
        
        logger.info(f"Loaded {len(df_clean)} clean offers and {len(df_skills)} skill extractions")
        
        # Create aggregations
        df_top_skills = aggregate_top_competences(df_skills, df_clean, top_n=50)
        df_salaries = aggregate_salaries_by_profile(df_clean)
        df_cities = aggregate_offers_by_city(df_clean)
        df_recruiters = aggregate_recruiters(df_clean)
        df_trends = aggregate_monthly_trends(df_clean)
        
        # Save to GOLD
        save_gold_tables(df_top_skills, df_salaries, df_cities, df_recruiters, df_trends, paths)
        
        # Generate summary
        summary = get_gold_summary(df_top_skills, df_salaries, df_cities, df_recruiters, df_trends)
        
        logger.info(f"\n GOLD AGGREGATION COMPLETE: 5 analytical tables created")
        return summary
    
    except Exception as e:
        logger.error(f"Gold aggregation failed: {e}")
        raise


if __name__ == "__main__":
    import re  # Needed for aggregate_top_competences
    run_gold_aggregation()
