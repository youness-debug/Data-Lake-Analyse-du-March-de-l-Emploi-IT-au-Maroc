"""
DATA LAKE ORCHESTRATION
Main entry point for the complete pipeline: Bronze → Silver → Gold
"""

import logging
import sys
from pathlib import Path
from datetime import datetime
from typing import Dict, Any

# Add pipeline to path
sys.path.insert(0, str(Path(__file__).parent / 'pipeline'))

from pipeline.utils import DataLakePaths, log_stage
from pipeline.bronze_ingestion import run_bronze_ingestion
from pipeline.silver_transform import run_silver_transformation
from pipeline.silver_nlp import run_silver_nlp
from pipeline.gold_aggregation import run_gold_aggregation
from analysis.analyse_marche import run_market_analysis

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


class DataLakePipeline:
    """Orchestrates the complete data lake pipeline."""
    
    def __init__(self, source_file: str = "data/raw_sources/offres_emploi_it_maroc.json"):
        self.source_file = source_file
        self.execution_log = {
            'start_time': datetime.now(),
            'stages': {}
        }
    
    def print_header(self):
        """Print welcome header."""
        header = """

                    MEXORA DATA LAKE PIPELINE                
              Bronze → Silver → Gold → Analytics                

        """
        print(header)
        logger.info("Starting data lake pipeline execution...")
    
    def print_footer(self):
        """Print completion summary."""
        duration = (datetime.now() - self.execution_log['start_time']).total_seconds()
        
        footer = f"""

                   PIPELINE COMPLETE                         
  Duration: {duration:.1f} seconds
  
  Stages completed:
"""
        for stage, status in self.execution_log['stages'].items():
            status_icon = "" if status.get('success') else ""
            footer += f"    {status_icon} {stage}\n"
        
        footer += """
  Next steps: Check analysis/reports/ for insights


        """
        print(footer)
    
    def run_stage(self, stage_name: str, stage_func, *args, **kwargs) -> Any:
        """Execute a single pipeline stage with error handling."""
        logger.info(f"\n{'='*70}")
        logger.info(f"  STAGE: {stage_name}")
        logger.info(f"{'='*70}\n")
        
        try:
            result = stage_func(*args, **kwargs)
            self.execution_log['stages'][stage_name] = {
                'success': True,
                'timestamp': datetime.now().isoformat()
            }
            logger.info(f" {stage_name} completed successfully\n")
            return result
        
        except Exception as e:
            self.execution_log['stages'][stage_name] = {
                'success': False,
                'error': str(e),
                'timestamp': datetime.now().isoformat()
            }
            logger.error(f" {stage_name} failed: {e}\n")
            raise
    
    def run_full_pipeline(self, skip_gold: bool = False, skip_analysis: bool = False) -> None:
        """Execute complete pipeline: Bronze → Silver → Gold → Analysis."""
        
        self.print_header()
        
        try:
            # ========== BRONZE ==========
            logger.info("\n" + "="*70)
            logger.info("  LAYER: BRONZE (Raw Data Archive)")
            logger.info("="*70)
            bronze_stats = self.run_stage(
                "Bronze Ingestion",
                run_bronze_ingestion,
                self.source_file
            )
            
            # ========== SILVER ==========
            logger.info("\n" + "="*70)
            logger.info("  LAYER: SILVER (Cleaned & Standardized)")
            logger.info("="*70)
            
            df_clean, silver_stats = self.run_stage(
                "Silver Transformation",
                run_silver_transformation
            )
            
            df_skills, nlp_stats, top_skills = self.run_stage(
                "Silver NLP (Skill Extraction)",
                run_silver_nlp
            )
            
            # ========== GOLD ==========
            if not skip_gold:
                logger.info("\n" + "="*70)
                logger.info("  LAYER: GOLD (Analytical Tables & KPIs)")
                logger.info("="*70)
                
                gold_summary = self.run_stage(
                    "Gold Aggregation",
                    run_gold_aggregation
                )
            
            # ========== ANALYSIS ==========
            if not skip_analysis:
                logger.info("\n" + "="*70)
                logger.info("  LAYER: ANALYSIS (Market Intelligence)")
                logger.info("="*70)
                
                report = self.run_stage(
                    "Market Analysis & Reporting",
                    run_market_analysis,
                    generate_report=True
                )
            
            self.print_footer()
            logger.info("Data lake pipeline executed successfully!")
        
        except Exception as e:
            logger.error(f"\nPipeline failed at stage with error: {e}")
            print("\n" + "="*70)
            print("PIPELINE FAILED")
            print("="*70)
            raise
    
    def run_bronze_only(self) -> None:
        """Run only Bronze ingestion."""
        self.print_header()
        try:
            bronze_stats = self.run_stage(
                "Bronze Ingestion",
                run_bronze_ingestion,
                self.source_file
            )
            print("\n Bronze ingestion complete")
        except Exception as e:
            print(f"\n Failed: {e}")
            raise
    
    def run_silver_only(self) -> None:
        """Run Bronze and Silver (no Gold/Analysis)."""
        self.print_header()
        try:
            bronze_stats = self.run_stage(
                "Bronze Ingestion",
                run_bronze_ingestion,
                self.source_file
            )
            df_clean, silver_stats = self.run_stage(
                "Silver Transformation",
                run_silver_transformation
            )
            df_skills, nlp_stats, _ = self.run_stage(
                "Silver NLP",
                run_silver_nlp
            )
            print("\n Silver layer complete")
        except Exception as e:
            print(f"\n Failed: {e}")
            raise


def main():
    """Main entry point with CLI options."""
    import argparse
    
    parser = argparse.ArgumentParser(
        description='Mexora Data Lake Pipeline Orchestration'
    )
    parser.add_argument(
        '--mode',
        choices=['full', 'bronze', 'silver', 'gold', 'analysis'],
        default='full',
        help='Pipeline execution mode'
    )
    parser.add_argument(
        '--source',
        default='data/raw_sources/offres_emploi_it_maroc.json',
        help='Source data file'
    )
    parser.add_argument(
        '--skip-gold',
        action='store_true',
        help='Skip Gold aggregation'
    )
    parser.add_argument(
        '--skip-analysis',
        action='store_true',
        help='Skip Analysis section'
    )
    
    args = parser.parse_args()
    
    pipeline = DataLakePipeline(source_file=args.source)
    
    if args.mode == 'full':
        pipeline.run_full_pipeline(
            skip_gold=args.skip_gold,
            skip_analysis=args.skip_analysis
        )
    elif args.mode == 'bronze':
        pipeline.run_bronze_only()
    elif args.mode == 'silver':
        pipeline.run_silver_only()
    elif args.mode == 'gold':
        if Path(args.source).exists():
            logger.error("For Gold mode, Bronze and Silver must be complete")
        pipeline.run_stage(
            "Gold Aggregation",
            run_gold_aggregation
        )
    elif args.mode == 'analysis':
        pipeline.run_stage(
            "Market Analysis",
            run_market_analysis,
            generate_report=True
        )


if __name__ == "__main__":
    main()
