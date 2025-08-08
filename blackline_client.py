import requests
import os
import base64
import json
import psycopg2
import pandas as pd
import hashlib
from datetime import datetime, timedelta
from pathlib import Path
from dotenv import load_dotenv
from urllib.parse import quote
import logging
from sqlalchemy import create_engine, text
from psycopg2.extras import execute_values
import numpy as np
import argparse
import sys

# Configure logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

class BlackLineDBClient:
    def __init__(self):
        load_dotenv(Path('.') / '.env')
        
        # BlackLine API configuration
        self.base_url = os.getenv("BASE_URL", "https://sbus.api.blackline.com")
        self.username = quote(os.getenv('B_USERNAME', ''), safe='')
        self.password = quote(os.getenv('B_PASSWORD', ''), safe='')
        self.client_id = quote(os.getenv('B_CLIENT_ID', ''), safe='')
        self.client_secret = quote(os.getenv('B_CLIENT_SECRET', ''), safe='')
        self.scope = quote(os.getenv('B_SCOPE', ''), safe='')
        
        # PostgreSQL configuration
        self.db_config = {
            'host': os.getenv('DB_HOST', 'localhost'),
            'port': os.getenv('DB_PORT', '5432'),
            'database': os.getenv('DB_NAME', 'zomato'),
            'user': os.getenv('DB_USER', 'postgres'),
            'password': os.getenv('DB_PASSWORD', 'admin')
        }
        
        # Create connection string for SQLAlchemy
        self.db_url = f"postgresql://{self.db_config['user']}:{self.db_config['password']}@{self.db_config['host']}:{self.db_config['port']}/{self.db_config['database']}"
        
        self.token = None
        self.token_expiry = None
        self.output_dir = Path("blackline_data")
        self.output_dir.mkdir(exist_ok=True)
        
        # Database setup
        self.init_database()
        
        self._validate_config()
    
    def _validate_config(self):
        """Validate required environment variables"""
        required_vars = ["B_USERNAME", "B_PASSWORD", "B_CLIENT_ID", "B_CLIENT_SECRET", "B_SCOPE"]
        missing_vars = [var for var in required_vars if not os.getenv(var)]
        
        db_required_vars = ["DB_HOST", "DB_NAME", "DB_USER", "DB_PASSWORD"]
        missing_db_vars = [var for var in db_required_vars if not os.getenv(var)]
        
        all_missing = missing_vars + missing_db_vars
        if all_missing:
            raise ValueError(f"Missing environment variables: {', '.join(all_missing)}")
    
    def get_db_connection(self):
        """Get PostgreSQL database connection"""
        try:
            conn = psycopg2.connect(**self.db_config)
            return conn
        except psycopg2.Error as e:
            logger.error(f"Database connection failed: {e}")
            raise
    
    def init_database(self):
        """Initialize database and create table if not exists"""
        try:
            conn = self.get_db_connection()
            cursor = conn.cursor()
            
            # Create table with all required columns
            cursor.execute('''
                CREATE TABLE IF NOT EXISTS blackline_mis (
                    id SERIAL PRIMARY KEY,
                    entity TEXT,
                    department TEXT,
                    category TEXT,
                    sub_category TEXT,
                    task_description TEXT,
                    frequency TEXT,
                    task_due_date TEXT,
                    preparer_name TEXT,
                    prepared_date TEXT,
                    preparer_timeliness TEXT,
                    approver_name TEXT,
                    approved_date TEXT,
                    approver_timeliness TEXT,
                    reviewer_name TEXT,
                    reviewed_date TEXT,
                    reviewer_timeliness TEXT,
                    file_source TEXT,
                    imported_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                    data_hash TEXT
                )
            ''')
            
            # Create unique index to prevent duplicates based on key fields
            cursor.execute('''
                CREATE UNIQUE INDEX IF NOT EXISTS idx_unique_record 
                ON blackline_mis (data_hash)
            ''')
            
            # Create index for file source
            cursor.execute('''
                CREATE INDEX IF NOT EXISTS idx_file_source 
                ON blackline_mis (file_source)
            ''')
            
            # Create index for imported_at
            cursor.execute('''
                CREATE INDEX IF NOT EXISTS idx_imported_at 
                ON blackline_mis (imported_at)
            ''')
            
            conn.commit()
            cursor.close()
            conn.close()
            
            logger.info("✓ PostgreSQL table 'blackline_mis' ready with duplicate prevention")
            
        except psycopg2.Error as e:
            logger.error(f"Database initialization error: {e}")
            raise
    
    def _is_token_valid(self):
        """Check if current token is valid and not expired"""
        if not self.token or not self.token_expiry:
            return False
        return datetime.now() < self.token_expiry
    
    def get_access_token(self):
        """Get OAuth2 access token if not valid"""
        if self._is_token_valid():
            logger.info("Using existing valid token")
            return self.token
        
        try:
            logger.info("Generating new access token...")
            headers = {"Content-Type": "application/x-www-form-urlencoded"}
            payload = (f'grant_type=password&client_id={self.client_id}&'
                      f'client_secret={self.client_secret}&scope={self.scope}&'
                      f'username={self.username}&password={self.password}')
            
            response = requests.post(f"{self.base_url}/connect/token", 
                                   headers=headers, data=payload, timeout=30)
            response.raise_for_status()
            
            token_data = response.json()
            self.token = token_data["access_token"]
            expires_in = token_data.get("expires_in", 3600)
            self.token_expiry = datetime.now() + timedelta(seconds=expires_in - 60)
            
            logger.info("✓ Token generated successfully")
            return self.token
            
        except requests.RequestException as e:
            raise Exception(f"Failed to get access token: {e}")
    
    def get_all_reports(self):
        """Get all available reports"""
        try:
            token = self.get_access_token()
            headers = {
                "Authorization": f"Bearer {token}",
                "Content-Type": "application/json"
            }
            
            response = requests.get(f"{self.base_url}/api/queryruns", 
                                  headers=headers, timeout=30)
            response.raise_for_status()
            
            reports = response.json()
            if not reports:
                raise Exception("No reports found")
            
            logger.info(f"Found {len(reports)} report(s)")
            return reports
            
        except requests.RequestException as e:
            raise Exception(f"Failed to get reports: {e}")
    
    def list_available_reports(self):
        """List all available reports with their IDs and names"""
        try:
            reports = self.get_all_reports()
            print(f"\n=== AVAILABLE REPORTS ({len(reports)}) ===")
            print(f"{'ID':<10} {'Name':<50} {'Status':<15}")
            print("-" * 80)
            
            for report in reports:
                report_id = report.get("id", "N/A")
                report_name = report.get("name", "Unnamed Report")
                status = report.get("status", "Unknown")
                
                # Truncate long names
                display_name = report_name[:47] + "..." if len(report_name) > 50 else report_name
                print(f"{report_id:<10} {display_name:<50} {status:<15}")
            
            return reports
            
        except Exception as e:
            logger.error(f"Error listing reports: {e}")
            return []
    
    def find_report_by_name(self, name_pattern):
        """Find reports by name pattern (case-insensitive)"""
        try:
            reports = self.get_all_reports()
            matching_reports = []
            
            for report in reports:
                report_name = report.get("name", "").lower()
                if name_pattern.lower() in report_name:
                    matching_reports.append(report)
            
            return matching_reports
            
        except Exception as e:
            logger.error(f"Error finding reports by name: {e}")
            return []
    
    def download_report(self, report_id, report_name=None):
        """Download a single report as Excel file"""
        try:
            token = self.get_access_token()
            headers = {
                'Accept': 'application/octet-stream',
                "Authorization": f"Bearer {token}",
            }
            
            export_url = f"{self.base_url}/api/completedqueryrun/{report_id}/excel"
            response = requests.get(export_url, headers=headers, timeout=60)
            response.raise_for_status()
            
            # Generate filename
            timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
            safe_name = report_name.replace('/', '_').replace('\\', '_') if report_name else f"report_{report_id}"
            filename = f"{safe_name}_{timestamp}.xlsx"
            filepath = self.output_dir / filename
            
            # Save file
            with open(filepath, 'wb') as f:
                f.write(response.content)
            
            logger.info(f"✓ Downloaded: {filename}")
            return filepath
            
        except requests.RequestException as e:
            logger.error(f"✗ Failed to download report {report_id}: {e}")
            return None
    
    def create_record_hash(self, row):
        """Create a improved hash for duplicate detection"""
        try:
            # Create hash based on key fields that identify unique records
            key_fields = [
                str(row.get('entity', '')).strip(),
                str(row.get('department', '')).strip(),
                str(row.get('category', '')).strip(),
                str(row.get('sub_category', '')).strip(),
                str(row.get('task_description', '')).strip(),
                str(row.get('task_due_date', '')).strip(),
                str(row.get('preparer_name', '')).strip(),
                str(row.get('prepared_date', '')).strip(),
                str(row.get('frequency', '')).strip()
            ]
            
            # Clean and normalize fields
            cleaned_fields = []
            for field in key_fields:
                # Remove extra spaces, convert to lowercase, handle NaN/None
                if pd.isna(field) or field in ['nan', 'None', 'NaT']:
                    cleaned_fields.append('')
                else:
                    cleaned_fields.append(str(field).lower().strip())
            
            # Join fields and create SHA256 hash (more reliable than MD5)
            combined_string = '|'.join(cleaned_fields)
            hash_value = hashlib.sha256(combined_string.encode('utf-8')).hexdigest()
            
            logger.debug(f"Hash created for: {combined_string[:100]}... -> {hash_value[:16]}...")
            return hash_value
            
        except Exception as e:
            logger.warning(f"Error creating hash: {e}, using fallback")
            # Fallback hash
            return hashlib.sha256(str(row).encode('utf-8')).hexdigest()
    
    def check_existing_records(self, df):
        """Check for existing records and filter out duplicates"""
        try:
            if df.empty:
                return df, 0
            
            # Create hashes for all records first
            logger.info("Creating hashes for duplicate detection...")
            df['data_hash'] = df.apply(self.create_record_hash, axis=1)
            
            conn = self.get_db_connection()
            cursor = conn.cursor()
            
            # Get existing hashes
            cursor.execute("SELECT data_hash FROM blackline_mis WHERE data_hash IS NOT NULL")
            existing_hashes = {row[0] for row in cursor.fetchall()}
            
            cursor.close()
            conn.close()
            
            logger.info(f"Found {len(existing_hashes)} existing hashes in database")
            
            if not existing_hashes:
                logger.info("No existing records found - all data will be inserted")
                return df, 0
            
            # Filter out duplicates
            initial_count = len(df)
            df_new = df[~df['data_hash'].isin(existing_hashes)].copy()
            duplicates_count = initial_count - len(df_new)
            
            logger.info(f"📊 Duplicate analysis: {initial_count} total, {duplicates_count} duplicates, {len(df_new)} new records")
            
            return df_new, duplicates_count
            
        except psycopg2.Error as e:
            logger.error(f"Error checking duplicates: {e}")
            # If error, proceed with all data but add hashes
            if 'data_hash' not in df.columns:
                df['data_hash'] = df.apply(self.create_record_hash, axis=1)
            return df, 0
    
    def parse_and_store_excel(self, filepath):
        """Parse Excel file and store data in PostgreSQL (avoiding duplicates)"""
        try:
            # Read Excel file - assuming data starts from row 6 (index 5)
            df = pd.read_excel(filepath, header=5)  # Skip first 5 rows, use row 6 as header
            
            # Clean column names and map to database columns
            df.columns = df.columns.str.strip()
            
            logger.info(f"Excel columns found: {list(df.columns)}")
            
            # Column mapping (adjust based on actual Excel column names)
            column_mapping = {
                'ENTITY': 'entity',
                'DEPARTMENT': 'department', 
                'CATEGORY': 'category',
                'SUB-CATEGORY': 'sub_category',
                'SUB CATEGORY': 'sub_category',  # Alternative naming
                'TASK DESCRIPTION': 'task_description',
                'FREQUENCY': 'frequency',
                'TASK DUE DATE': 'task_due_date',
                'PREPARER NAME': 'preparer_name',
                'PREPARED DATE': 'prepared_date',
                'PREPARER TIMELINESS': 'preparer_timeliness',
                'APPROVER NAME': 'approver_name',
                'APPROVED DATE': 'approved_date',
                'APPROVER TIMELINESS': 'approver_timeliness',
                'REVIEWER NAME': 'reviewer_name',
                'REVIEWED DATE': 'reviewed_date',
                'REVIEWER TIMELINESS': 'reviewer_timeliness'
            }
            
            # Rename columns
            df.rename(columns=column_mapping, inplace=True)
            
            # Add metadata
            df['file_source'] = filepath.name
            
            # Remove rows where all main columns are empty
            df = df.dropna(how='all', subset=['entity', 'department', 'category'])
            
            # Convert dates to strings to handle different date formats
            date_columns = ['task_due_date', 'prepared_date', 'approved_date', 'reviewed_date']
            for col in date_columns:
                if col in df.columns:
                    df[col] = df[col].astype(str).replace('NaT', '').replace('nan', '')
            
            # Fill NaN values with empty strings and handle None values
            df = df.fillna('')
            df = df.replace({np.nan: '', None: '', 'nan': '', 'NaT': ''})
            
            if df.empty:
                logger.warning(f"No valid data found in {filepath.name}")
                return 0
            
            logger.info(f"Found {len(df)} rows of data before duplicate check")
            
            # Check for duplicates and filter
            df_new, duplicates_count = self.check_existing_records(df)
            
            if df_new.empty:
                logger.info(f"✓ All records from {filepath.name} already exist in database")
                return 0
            
            # Insert only new data into PostgreSQL
            try:
                # Use SQLAlchemy for easier DataFrame insertion
                engine = create_engine(self.db_url)
                
                # Define expected columns in correct order
                expected_columns = [
                    'entity', 'department', 'category', 'sub_category', 'task_description',
                    'frequency', 'task_due_date', 'preparer_name', 'prepared_date', 
                    'preparer_timeliness', 'approver_name', 'approved_date', 
                    'approver_timeliness', 'reviewer_name', 'reviewed_date', 
                    'reviewer_timeliness', 'file_source', 'data_hash'
                ]
                
                # Ensure all expected columns exist
                for col in expected_columns:
                    if col not in df_new.columns:
                        df_new[col] = ''
                
                # Select only the columns we want to insert
                df_to_insert = df_new[expected_columns].copy()
                
                # Insert data using pandas to_sql with SQLAlchemy
                rows_inserted = df_to_insert.to_sql(
                    'blackline_mis', 
                    engine, 
                    if_exists='append', 
                    index=False,
                    method='multi'
                )
                
                engine.dispose()
                
                logger.info(f"✓ Inserted {len(df_to_insert)} new rows from {filepath.name}")
                
                if duplicates_count > 0:
                    logger.info(f"⚠️ Skipped {duplicates_count} duplicate records")
                
                return len(df_to_insert)
                
            except Exception as e:
                if "duplicate key value violates unique constraint" in str(e):
                    logger.warning(f"Some duplicate records detected during insertion for {filepath.name}")
                    # Try inserting with ON CONFLICT DO NOTHING
                    return self._insert_with_conflict_handling(df_to_insert, filepath.name)
                else:
                    raise e
                
        except Exception as e:
            logger.error(f"✗ Failed to process {filepath}: {e}")
            return 0
    
    def _insert_with_conflict_handling(self, df_to_insert, filename):
        """Insert records with PostgreSQL ON CONFLICT handling"""
        try:
            conn = self.get_db_connection()
            cursor = conn.cursor()
            
            # Prepare data for insertion
            columns = list(df_to_insert.columns)
            column_names = ', '.join(columns)
            placeholders = ', '.join(['%s' for _ in columns])
            
            # Create INSERT statement with ON CONFLICT DO NOTHING
            insert_sql = f"""
                INSERT INTO blackline_mis ({column_names}) 
                VALUES %s
                ON CONFLICT (data_hash)
                DO NOTHING
            """
            
            # Convert DataFrame to list of tuples
            data_tuples = [tuple(row) for row in df_to_insert.values]
            
            # Execute batch insert
            execute_values(cursor, insert_sql, data_tuples, template=None, page_size=1000)
            
            inserted_count = cursor.rowcount
            conn.commit()
            cursor.close()
            conn.close()
            
            logger.info(f"✓ Conflict-safe insert completed for {filename}: {inserted_count} rows inserted")
            return inserted_count
            
        except psycopg2.Error as e:
            logger.error(f"Error in conflict handling insert: {e}")
            if conn:
                conn.rollback()
                conn.close()
            return 0
    
    def process_specific_report(self, report_identifier):
        """Process a specific report by ID or name"""
        try:
            reports = self.get_all_reports()
            target_report = None
            
            # Try to find by ID first
            if report_identifier.isdigit():
                report_id = int(report_identifier)
                for report in reports:
                    if report.get("id") == report_id:
                        target_report = report
                        break
            
            # If not found by ID, try by name
            if not target_report:
                for report in reports:
                    if report_identifier.lower() in report.get("name", "").lower():
                        target_report = report
                        break
            
            if not target_report:
                logger.error(f"Report not found: {report_identifier}")
                return 0, [], [report_identifier]
            
            report_id = target_report.get("id")
            report_name = target_report.get("name", f"report_{report_id}")
            
            logger.info(f"Processing specific report: {report_name} (ID: {report_id})")
            
            # Download and process the report
            filepath = self.download_report(report_id, report_name)
            if filepath:
                rows_inserted = self.parse_and_store_excel(filepath)
                if rows_inserted >= 0:
                    return rows_inserted, [filepath.name], []
                else:
                    return 0, [], [filepath.name]
            else:
                return 0, [], [f"report_{report_id}"]
                
        except Exception as e:
            logger.error(f"Error processing specific report: {e}")
            return 0, [], [report_identifier]
    
    def download_and_store_all_reports(self):
        """Download all reports and store in PostgreSQL (avoiding duplicates)"""
        try:
            reports = self.get_all_reports()
            total_rows = 0
            processed_files = []
            failed_files = []
            
            for report in reports:
                report_id = report.get("id")
                report_name = report.get("name", f"report_{report_id}")
                
                logger.info(f"Processing report: {report_name} (ID: {report_id})")
                
                # Download report
                filepath = self.download_report(report_id, report_name)
                if filepath:
                    # Parse and store in database
                    rows_inserted = self.parse_and_store_excel(filepath)
                    if rows_inserted >= 0:  # Include files with all duplicates as successfully processed
                        total_rows += rows_inserted
                        processed_files.append(filepath.name)
                    else:
                        failed_files.append(filepath.name)
                else:
                    failed_files.append(f"report_{report_id}")
            
            return total_rows, processed_files, failed_files
            
        except Exception as e:
            logger.error(f"Error in processing: {e}")
            return 0, [], []
    
    def get_database_stats(self):
        """Get statistics from the PostgreSQL database"""
        try:
            conn = self.get_db_connection()
            cursor = conn.cursor()
            
            # Total records
            cursor.execute("SELECT COUNT(*) FROM blackline_mis")
            total_records = cursor.fetchone()[0]
            
            # Records by entity
            cursor.execute("""
                SELECT entity, COUNT(*) as count 
                FROM blackline_mis 
                WHERE entity != '' AND entity IS NOT NULL
                GROUP BY entity 
                ORDER BY count DESC 
                LIMIT 10
            """)
            top_entities = cursor.fetchall()
            
            # Recent imports
            cursor.execute("""
                SELECT file_source, COUNT(*) as count, MAX(imported_at) as last_import
                FROM blackline_mis 
                GROUP BY file_source 
                ORDER BY last_import DESC 
                LIMIT 5
            """)
            recent_imports = cursor.fetchall()
            
            # Hash coverage
            cursor.execute("SELECT COUNT(*) FROM blackline_mis WHERE data_hash IS NOT NULL AND data_hash != ''")
            hashed_records = cursor.fetchone()[0]
            
            cursor.close()
            conn.close()
            
            logger.info(f"\n=== DATABASE STATISTICS ===")
            logger.info(f"📊 Total records: {total_records}")
            logger.info(f"🔒 Records with hash: {hashed_records} ({(hashed_records/total_records*100):.1f}%)" if total_records > 0 else "🔒 Records with hash: 0")
            
            if top_entities:
                logger.info(f"🏢 Top entities:")
                for entity, count in top_entities:
                    logger.info(f"   {entity}: {count} records")
            
            if recent_imports:
                logger.info(f"📁 Recent imports:")
                for file_source, count, last_import in recent_imports:
                    logger.info(f"   {file_source}: {count} records ({last_import})")
            
            return {
                'total_records': total_records,
                'hashed_records': hashed_records,
                'top_entities': top_entities,
                'recent_imports': recent_imports
            }
            
        except psycopg2.Error as e:
            logger.error(f"Database stats error: {e}")
            return None

def main():
    parser = argparse.ArgumentParser(description='BlackLine Data Import Tool')
    parser.add_argument('--mode', choices=['all', 'list', 'specific'], default='all',
                      help='Mode: all (process all reports), list (show available reports), specific (process one report)')
    parser.add_argument('--report', type=str, 
                      help='Report ID or name pattern for specific mode')
    parser.add_argument('--stats', action='store_true',
                      help='Show database statistics after processing')
    
    args = parser.parse_args()
    
    try:
        client = BlackLineDBClient()
        
        if args.mode == 'list':
            # List all available reports
            reports = client.list_available_reports()
            print(f"\nUse --mode specific --report <ID_or_NAME> to process a specific report")
            return
        
        elif args.mode == 'specific':
            if not args.report:
                logger.error("--report parameter is required for specific mode")
                print("Usage: python script.py --mode specific --report <ID_or_NAME>")
                return
            
            # Process specific report
            total_rows, processed_files, failed_files = client.process_specific_report(args.report)
            
        else:  # mode == 'all'
            # Process all reports
            total_rows, processed_files, failed_files = client.download_and_store_all_reports()
        
        # Final summary
        logger.info(f"\n=== PROCESSING SUMMARY ===")
        logger.info(f"✓ Successfully processed: {len(processed_files)} files")
        logger.info(f"✓ New rows inserted: {total_rows}")
        logger.info(f"✗ Failed files: {len(failed_files)}")
        logger.info(f"📁 Files saved in: {client.output_dir.absolute()}")
        logger.info(f"🗄️ Database: PostgreSQL - {client.db_config['host']}:{client.db_config['port']}/{client.db_config['database']}")
        logger.info(f"🔍 Duplicate prevention: ACTIVE")
        
        if failed_files:
            logger.warning(f"Failed files: {failed_files}")
        
        if total_rows > 0:
            logger.info(f"\n🎉 Success! Imported {total_rows} rows to PostgreSQL database.")
        else:
            logger.warning("No new data was imported.")
        
        # Show database statistics if requested or if data was processed
        if args.stats or total_rows > 0:
            client.get_database_stats()
            
    except ValueError as e:
        logger.error(f"Configuration Error: {e}")
        print("\nRequired environment variables:")
        print("BlackLine API: B_USERNAME, B_PASSWORD, B_CLIENT_ID, B_CLIENT_SECRET, B_SCOPE")
        print("PostgreSQL: DB_HOST, DB_NAME, DB_USER, DB_PASSWORD, DB_PORT (optional)")
    except Exception as e:
        logger.error(f"Unexpected error: {e}")

if __name__ == "__main__":
    main()