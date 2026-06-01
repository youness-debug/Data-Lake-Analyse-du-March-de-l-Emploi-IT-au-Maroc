"""
MARKET ANALYSIS
DuckDB-based analytical queries on GOLD layer data.
Provides insights, reports, and business intelligence.
"""

import logging
import duckdb
from pathlib import Path
from typing import List, Dict, Any
import pandas as pd

from pipeline.utils import DataLakePaths, log_stage

logger = logging.getLogger(__name__)


class MarketAnalysis:
    """DuckDB-based analysis engine for the data lake."""
    
    def __init__(self, paths: DataLakePaths = None):
        self.paths = paths or DataLakePaths()
        self.conn = duckdb.connect(':memory:')
        self._load_tables()
    
    def _load_tables(self) -> None:
        """Load GOLD layer tables into DuckDB."""
        log_stage("ANALYSIS: Loading GOLD tables into DuckDB")
        
        tables = {
            'top_competences': self.paths.gold_skills_file(),
            'salaires_par_profil': self.paths.gold_salaries_file(),
            'offres_par_ville': self.paths.gold_cities_file(),
            'entreprises_recruteurs': self.paths.gold_recruiters_file(),
            'tendances_mensuelles': self.paths.gold_trends_file(),
        }
        
        for table_name, filepath in tables.items():
            try:
                df = pd.read_parquet(filepath)
                self.conn.register(table_name, df)
                logger.info(f"  Loaded {table_name}: {len(df)} rows")
            except FileNotFoundError:
                logger.warning(f"  Table not found: {filepath}")
    
    def query(self, sql: str, description: str = "") -> pd.DataFrame:
        """Execute DuckDB query and return results."""
        try:
            result = self.conn.execute(sql).fetchdf()
            if description:
                logger.info(f" {description}: {len(result)} results")
            return result
        except Exception as e:
            logger.error(f"Query failed: {e}")
            logger.error(f"SQL: {sql}")
            raise
    
    # ========== COMPETENCY ANALYSIS ==========
    
    def top_skills_by_demand(self, limit: int = 20) -> pd.DataFrame:
        """Top most demanded skills."""
        sql = f"""
            SELECT 
                competence,
                frequency as demand_count,
                nb_offers,
                ROUND(avg_salary, 0) as avg_salary_mad,
                rank
            FROM top_competences
            LIMIT {limit}
        """
        return self.query(sql, f"Top {limit} most demanded skills")
    
    def skills_salary_premium(self) -> pd.DataFrame:
        """Skills with highest salary premium."""
        sql = """
            SELECT 
                competence,
                ROUND(avg_salary, 0) as avg_salary_mad,
                frequency,
                ROUND(avg_salary / 
                    (SELECT AVG(avg_salary) FROM top_competences WHERE avg_salary IS NOT NULL), 2) 
                    as salary_premium_ratio
            FROM top_competences
            WHERE avg_salary IS NOT NULL AND frequency > 10
            ORDER BY avg_salary DESC
            LIMIT 20
        """
        return self.query(sql, "Top 20 high-salary skills")
    
    # ========== SALARY ANALYSIS ==========
    
    def salary_by_profile(self, limit: int = 20) -> pd.DataFrame:
        """Highest paying job profiles."""
        sql = f"""
            SELECT 
                titre_poste,
                ROUND(sal_min_median, 0) as median_salary_mad,
                ROUND(sal_min_mean, 0) as avg_salary_mad,
                sal_count as salary_samples,
                ROUND(avg_exp_required, 1) as avg_exp_years,
                total_offers
            FROM salaires_par_profil
            WHERE sal_count >= 3
            ORDER BY sal_min_median DESC
            LIMIT {limit}
        """
        return self.query(sql, f"Top {limit} profiles by salary")
    
    def salary_range_analysis(self) -> pd.DataFrame:
        """Statistical summary of salaries across profiles."""
        sql = """
            SELECT 
                'Salary Range Analysis' as metric,
                ROUND(MIN(sal_min_median), 0) as min_median_salary,
                ROUND(AVG(sal_min_median), 0) as avg_median_salary,
                ROUND(MAX(sal_min_median), 0) as max_median_salary,
                ROUND(STDDEV_POP(sal_min_median), 0) as stddev_salary,
                COUNT(*) as total_profiles
            FROM salaires_par_profil
            WHERE sal_count >= 3 AND sal_min_median IS NOT NULL
        """
        return self.query(sql, "Salary statistics")
    
    # ========== GEOGRAPHIC ANALYSIS ==========
    
    def offers_by_city(self) -> pd.DataFrame:
        """Job market by city."""
        sql = """
            SELECT 
                ville,
                nb_offers,
                nb_companies,
                ROUND(avg_salary_min, 0) as avg_salary_min_mad,
                ROUND(avg_salary_max, 0) as avg_salary_max_mad,
                ROUND(remote_percentage, 1) as remote_percentage,
                ROUND(avg_salary_min / 
                    (SELECT AVG(avg_salary_min) FROM offres_par_ville WHERE avg_salary_min IS NOT NULL), 2) 
                    as salary_index
            FROM offres_par_ville
            ORDER BY nb_offers DESC
        """
        return self.query(sql, f"Market by city")
    
    def remote_vs_onsite(self) -> pd.DataFrame:
        """Remote work prevalence."""
        sql = """
            SELECT 
                ville,
                nb_offers,
                nb_remote_offers,
                ROUND(remote_percentage, 1) as remote_percentage,
                ROUND(100 - remote_percentage, 1) as onsite_percentage
            FROM offres_par_ville
            WHERE nb_offers > 0
            ORDER BY remote_percentage DESC
        """
        return self.query(sql, "Remote work prevalence by city")
    
    # ========== RECRUITER ANALYSIS ==========
    
    def top_recruiters(self, limit: int = 30) -> pd.DataFrame:
        """Most active recruiting companies."""
        sql = f"""
            SELECT 
                entreprise,
                nb_offers,
                ville,
                ROUND(avg_salary_min, 0) as avg_salary_min_mad,
                ROUND(avg_salary_max, 0) as avg_salary_max_mad,
                sources
            FROM entreprises_recruteurs
            ORDER BY nb_offers DESC
            LIMIT {limit}
        """
        return self.query(sql, f"Top {limit} recruiting companies")
    
    def recruiter_concentration(self) -> pd.DataFrame:
        """Market concentration metrics."""
        sql = """
            WITH recruiter_stats AS (
                SELECT 
                    COUNT(*) as total_recruiters,
                    SUM(nb_offers) as total_offers,
                    ROUND(AVG(nb_offers), 2) as avg_offers,
                    ROUND(SUM(CASE WHEN nb_offers >= 10 THEN nb_offers ELSE 0 END) * 100.0 / SUM(nb_offers), 1) as pct_by_top10
                FROM entreprises_recruteurs
            )
            SELECT 
                total_recruiters,
                total_offers,
                avg_offers,
                pct_by_top10 as pct_offers_from_top10
            FROM recruiter_stats
        """
        return self.query(sql, "Market concentration analysis")
    
    # ========== TREND ANALYSIS ==========
    
    def market_evolution(self) -> pd.DataFrame:
        """Monthly market trends."""
        sql = """
            SELECT 
                year_month,
                nb_new_offers,
                nb_companies,
                ROUND(avg_salary, 0) as avg_salary_mad,
                ROUND(offers_mom_change, 1) as mom_percentage_change,
                dominant_source
            FROM tendances_mensuelles
            ORDER BY year_month
        """
        return self.query(sql, "Market evolution over time")
    
    def growth_metrics(self) -> pd.DataFrame:
        """Overall market growth."""
        sql = """
            WITH first_month AS (
                SELECT nb_new_offers as first_month_offers 
                FROM tendances_mensuelles 
                ORDER BY year_month 
                LIMIT 1
            ),
            last_month AS (
                SELECT nb_new_offers as last_month_offers 
                FROM tendances_mensuelles 
                ORDER BY year_month DESC 
                LIMIT 1
            )
            SELECT 
                (SELECT COUNT(*) FROM tendances_mensuelles) as total_months,
                (SELECT SUM(nb_new_offers) FROM tendances_mensuelles) as total_offers,
                (SELECT AVG(nb_new_offers) FROM tendances_mensuelles) as avg_monthly_offers,
                (SELECT first_month_offers FROM first_month) as first_month_offers,
                (SELECT last_month_offers FROM last_month) as last_month_offers,
                ROUND(
                    ((SELECT last_month_offers FROM last_month) - 
                     (SELECT first_month_offers FROM first_month)) * 100.0 / 
                    (SELECT first_month_offers FROM first_month), 
                    1
                ) as overall_growth_percentage
        """
        return self.query(sql, "Overall market growth")
    
    # ========== COMPOSITE INSIGHTS ==========
    
    def market_demand_supply_mismatch(self) -> pd.DataFrame:
        """Identify skills with high demand but low supply."""
        sql = """
            SELECT 
                competence,
                frequency as demand,
                ROUND(avg_salary, 0) as avg_salary_mad,
                CASE 
                    WHEN frequency > 100 THEN 'Very High Demand'
                    WHEN frequency > 50 THEN 'High Demand'
                    WHEN frequency > 20 THEN 'Medium Demand'
                    ELSE 'Low Demand'
                END as demand_category,
                CASE 
                    WHEN avg_salary > 20000 THEN 'High Value'
                    WHEN avg_salary > 15000 THEN 'Medium Value'
                    ELSE 'Lower Value'
                END as value_category
            FROM top_competences
            WHERE frequency > 10 AND avg_salary IS NOT NULL
            ORDER BY (frequency * COALESCE(avg_salary, 15000)) DESC
            LIMIT 30
        """
        return self.query(sql, "High-demand, valuable skills")
    
    def city_skill_profiles(self) -> pd.DataFrame:
        """Skill composition by city (from offers_par_ville)."""
        sql = """
            SELECT 
                ville,
                nb_offers,
                nb_companies,
                ROUND(avg_salary_min, 0) as avg_salary_mad,
                CASE 
                    WHEN nb_offers > 500 THEN 'Major Hub'
                    WHEN nb_offers > 100 THEN 'Growth Hub'
                    ELSE 'Emerging'
                END as city_category
            FROM offres_par_ville
            ORDER BY nb_offers DESC
        """
        return self.query(sql, "City market classification")
    
    # ========== REPORTING ==========
    
    def generate_report(self) -> Dict[str, Any]:
        """Generate comprehensive market report."""
        log_stage("ANALYSIS: Generating comprehensive report")
        
        report = {
            'timestamp': pd.Timestamp.now().isoformat(),
            'top_skills': self.top_skills_by_demand(20),
            'high_salary_skills': self.skills_salary_premium(),
            'top_profiles': self.salary_by_profile(20),
            'salary_stats': self.salary_range_analysis(),
            'cities': self.offers_by_city(),
            'remote_work': self.remote_vs_onsite(),
            'top_recruiters': self.top_recruiters(30),
            'market_concentration': self.recruiter_concentration(),
            'evolution': self.market_evolution(),
            'growth': self.growth_metrics(),
            'high_value_skills': self.market_demand_supply_mismatch(),
            'city_profiles': self.city_skill_profiles(),
        }
        
        logger.info(f"Report generated with {len(report)} sections")
        return report
    
    def export_report_to_files(self, report: Dict[str, Any], output_dir: str = "reports") -> None:
        """Export report sections to CSV files."""
        log_stage("ANALYSIS: Exporting report")
        
        output_path = Path(output_dir)
        output_path.mkdir(parents=True, exist_ok=True)
        
        for section_name, data in report.items():
            if isinstance(data, pd.DataFrame):
                filepath = output_path / f"{section_name}.csv"
                data.to_csv(filepath, index=False, encoding='utf-8')
                logger.info(f"  Exported {section_name}: {filepath}")


def run_market_analysis(generate_report: bool = True) -> Dict[str, Any]:
    """
    Main entry point for market analysis.
    """
    try:
        paths = DataLakePaths()
        engine = MarketAnalysis(paths)
        
        if generate_report:
            report = engine.generate_report()
            engine.export_report_to_files(report)
            logger.info(f"\n MARKET ANALYSIS COMPLETE: Report generated in 'reports/' folder")
            return report
        else:
            logger.info(" Analysis engine initialized")
            return {'engine': engine}
    
    except Exception as e:
        logger.error(f"Market analysis failed: {e}")
        raise


if __name__ == "__main__":
    run_market_analysis()
