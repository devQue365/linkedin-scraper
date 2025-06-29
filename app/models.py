import logging
from dataclasses import dataclass
from typing import Optional, List, Dict, Tuple
import threading
import psycopg
from psycopg.rows import dict_row
import time
import hashlib
import urllib
from functools import wraps
import sys
import os
import settings

# Configure logging
logging.basicConfig(
    level = logging.INFO,
    format = "Time : %(asctime)s\nLevel : %(levelname)s\nModule : %(module)s\nFunction: %(funcName)s\nLine : %(lineno)d\nMessage : %(message)s\nLogger : %(name)s\n\n",
    datefmt="%d/%m/%Y %I:%M:%S %p",
    handlers = [
        logging.FileHandler(filename = settings.settings.log_file, mode='w', encoding = 'utf-8'), # for file stream handler
        logging.StreamHandler() # for console stream handler
    ]
)


# Instantiate the logger
logger = logging.getLogger('models_logger')

# Database connection string
DATABASE_CONN_STRING = f"host={settings.settings.database_host} dbname={settings.settings.database_name} user={settings.settings.database_user} password={settings.settings.database_password}"

@dataclass
class SearchConfig:
    """Configuration for search parameters"""
    location: Optional[str] = None
    skills: Optional[List[str]] = None
    job_title: Optional[str] = None
    target_company: Optional[str] = None
    max_results_per_query = settings.settings.max_results_per_query
    max_pages_per_query = settings.settings.max_pages_per_query
    concurrent_requests = settings.settings.concurrent_requests
    # delay_between_requests: Tuple[int, int] = (2,5)
    # delay_between_pages = Tuple[int, int] = (3,8)
    proxies_enabled: bool = False
    proxy_list: Optional[List[str]] = None

@dataclass
class ProfileResult:
    """Linkedin profile result structure"""
    url: str
    title: str
    snippet: str
    search_query: str
    page_number: str
    timestamp: str
    # Optional fields
    name: Optional[str] = None
    location: Optional[str] = None
    company: Optional[str] = None

class ProxyManager:
    """Manages proxy rotation for requests"""
    def __init__(self, proxy_list: List[str] = None):
        self.proxies = proxy_list
        self.current_idx = 0 # (current index = 0)
        self.lock = threading.lock() # avoid race conditions
        self.failed_proxies = set() # avoid duplicates


    # To circulate and get a proxy

class DatabaseManager:
    """Manages Postgres database for storing results and avoiding duplicates"""          
    # Decorator to check database connection
    @staticmethod
    def run_db_conn_check(func):
        """Runs a database connection check before performing the database related operation"""
        @wraps(func)
        def wrapper_check_conn(*args, **kwargs):
            while(True):
                try:
                    conn = psycopg.connect(f"host={settings.settings.database_host} dbname={settings.settings.database_name} user={settings.settings.database_user} password={settings.settings.database_password}")
                    logger.info("successfully connected to database !")
                    result = func(*args, conn=conn, **kwargs)
                    conn.commit()
                    conn.close()
                    # log the event
                    return result
                except Exception as e:
                    logger.error(f"database_error : {str(e)}")
                    # If database not created then create a database with the name specified by the user (Note: autocommit needs to be set to True)
                    with psycopg.connect(f"host={settings.settings.database_host} dbname=postgres user={settings.settings.database_user} password={settings.settings.database_password}", autocommit=True) as conn:
                        with conn.cursor() as cursor:
                            # check if the database exists or not
                            cursor.execute("""
                                SELECT 1 FROM pg_database WHERE datname = '%s';
                            """ % (settings.settings.database_name,))
                            exists = cursor.fetchone() is not None
                            if not exists:
                                # create the database
                                cursor.execute("""CREATE DATABASE %s;""" % settings.settings.database_name)
                                logger.info("Created %s database.", settings.settings.database_name)
                    time.sleep(2)
        return wrapper_check_conn

    def __init__(self):
        self.init_database() # initialize the database

    @run_db_conn_check
    def init_database(self, conn = None):
        """Initialize database schema"""
        # create a cursor object
        cursor = conn.cursor(row_factory=dict_row)
        # instantiate table structure
        cursor.execute('''
            CREATE TABLE IF NOT EXISTS profiles (
                id SERIAL PRIMARY KEY,
                url TEXT UNIQUE NOT NULL,
                title TEXT,
                snippet TEXT,
                search_query TEXT,
                page_number INT,
                timestamp TIMESTAMPTZ DEFAULT now(),
                name TEXT,
                location TEXT,
                company TEXT,
                url_hash TEXT UNIQUE
            )
        ''')
        
        cursor.execute('''
            CREATE TABLE IF NOT EXISTS search_sessions (
                id SERIAL PRIMARY KEY,
                session_id TEXT UNIQUE,
                config TEXT,
                total_results INT,
                start_time TEXT,
                end_time TEXT,
                status TEXT
            )
        ''')
        logger.info("The database has been initalized !")

    @run_db_conn_check
    def is_profile_exists(self, url: str, conn = None) -> bool:
        """Checks if the profile aldready exists in the database"""
        # generate a hexa message digest of the input url
        url_hash = hashlib.sha256(url.encode()).hexdigest()
        cursor = conn.cursor(row_factory = dict_row)
        # Check if the url hash exists in the profile database or not
        cursor.execute("""
            SELECT * FROM profiles WHERE url_hash = %s;
    """ % url_hash)
        is_exists = cursor.fetchone() is not None
        return is_exists

    @run_db_conn_check
    def save_profile(self, profile: ProfileResult, conn = None) -> bool:
        "Saves profile data to database and return boolean flag indicating whether success or not"
        try:
            # Generate profile url hash
            url_hash = hashlib.sha256(profile.url.encode()).hexadigest()
            cursor = conn.cursor(row_factory = dict_row)
            # Save the profile
            cursor.execute("""
                INSERT INTO profiles (url, title, snippet, search_query, page_number, timestamp, name, location, company, url_hash) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s);
            """ %(profile.url, profile.title, profile.snippet, profile.search_query,
                profile.page_number, profile.timestamp, profile.name, profile.location,
                profile.company, url_hash))
            logger.info("Successfuly saved the profile data !")
            return True
        except Exception as e:
            logger.error("Failed to save profile data !")
            return False
    
    @run_db_conn_check
    def get_all_profiles(self, conn = None) -> List[ProfileResult] | None:
        """Retreives all the profiles from database"""
        try:
            cursor = conn.cursor(row_factory = dict_row)
            # Execute the query to retreive all the profiles
            cursor.execute("""
                SELECT * FROM profiles ORDER BY id DESC;
            """)
            records = cursor.fetchall() # returns a list of dicts(records)
            # Covert to Profile result object
            profile_list = []
            for record in records:
                profile = ProfileResult(
                    url = record['url'],
                    title = record['title'],
                    snippet = record['snippet'],
                    search_query = record['search_query'],
                    page_number = record['page_number'],
                    timestamp = record['timestamp'],
                    name = record['name'],
                    location = record['location'],
                    company = record['company']
                )
                profile_list.append(profile)
            return profile_list
        except Exception as e:
            logger.error(str(e))
            return None
        
dbm = DatabaseManager()

ans = dbm.get_all_profiles()
print(ans)
'''
INSERT INTO profiles (url, title, snippet, search_query, page_number, name, location, company, url_hash) VALUES ('http', 'halo', 'abc is this side', 'search linkedin fool', 1, 'a', 'b', 'c', 'd');

'''