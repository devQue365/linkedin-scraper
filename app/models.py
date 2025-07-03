import logging
import httpx
import asyncio
from queue import Queue
from datetime import datetime
from dataclasses import dataclass
from typing import Optional, List, Dict, Tuple, IO
import psycopg
from psycopg.rows import dict_row
import time
import csv
import hashlib
import urllib
from functools import wraps
from urllib.parse import quote_plus, urlencode
import random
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

# Fake useragents for real time spoofing
SCRAPEOPS_API_KEY = settings.settings.scrapeops_api_key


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

# class ProxyManager:
#     """Manages proxy rotation while scraping"""
#     async def __init__(self, proxy_list: List[str] = None):
#         """Initialize the proxy manager"""
#         self.proxy_list = proxy_list
#         self.lock = asyncio.lock() # avoid race conditions
#         self.failed_proxies = set() # avoid duplicates
#         self.headers : List[Dict[str, str]] = await self.get_headers() # Get valid headers
#         self.session: httpx.Client = httpx.AsyncClient() # Proxy Manager exclusive Client Connection pool
#         # API key to get valid headers
#         self.api_key = {
#             'api_key': SCRAPEOPS_API_KEY,
#             'num_results': 100
#         } 

    
#     async def get_headers(self)->Dict[str, List[Dict[str, str]]]:
#         """Returns a JSON object containing valid headers"""
#         try:
#             r = await self.session.get('http://headers.scrapeops.io/v1/browser-headers?' + self.api_key, follow_redirects=True)
#             logger.info("Successfully fetched valid headers")
#         except Exception as e:
#             # If no header found then can't process the request
#             logger.critical("Could not fetch valid headers\n%s" % str(e))
#             return []
#         json_response = r.json()
#         return json_response.get('result', [])

#     @staticmethod
#     def get_random_header(header_list) -> Dict[str, str]:
#         """Returns a random header from the list of valid headers"""
#         random_index = randint(0, len(header_list) - 1)
#         return header_list[random_index] 

    
#     def construct_proxy_url(self, proxy: Dict[str, str]):
#         """
#         Constructs a valid proxy url string from proxy credentials\n
#         Expected format :\n ```
#         {
#             'user': proxy_username,
#             'password': proxy_password,
#             'host': host,
#             'port': port
#         }
#         ```\n
#         Expected output : ```proxy_username:proxy_password@host:port```
#         """
#         return f"{proxy['user']}:{proxy['password']}@{proxy['host']}:{proxy['port']}"
    

    
#     async def check_proxy(self, proxy: str):
#         """Check proxies from a pool of proxies"""
#         # Only proceed if header list is available
#         assert self.headers, logger.critical("Cannot continue with checking proxies as the header list to be refered is empty !")
#         # Construct the proxy url
#         proxy_url = self.construct_proxy_url(proxy)
#         # Implicitly get valid headers
#         header_to_be_used = ProxyManager.get_random_header(self.headers)
#         # Get random headers fot the current instance
#         httpx_headers = httpx.Headers(header_to_be_used)
#         # Line up the proxy according to a specific format
#         proxies = {
#             "all://": f"http://{proxy_url}",
#         }

#         try:
#             r = await self.session.get('https://httpbin.org/headers', headers=httpx_headers, prox follow_redirects=True)
#             logger.info("Checking for %s ..." % proxy)
#             if r.status_code == 200:
#                 logger.info("Proxy %s worked correctly !\n\n" % proxy)
#                 return proxy
#             logger.warning("Proxy %s failed !\n\n" % proxy)
#         except Exception as e:

    
#     async def mark_proxy_as_failed(self, proxy: str):
#             async with self.lock:
#                 self.failed_proxies.add(proxy)




class ProxyManager:
    """Manages proxy related operations"""
    def __init__(self, proxy_list: Optional[List[Dict[str, str]]] = None):
        self.proxies = proxy_list
        self.clients: Dict[str, httpx.Client] = dict() # Holds client sessions to manage proxies and can be reused 
        self.api_key: Dict[str, str] = {
            'api_key': SCRAPEOPS_API_KEY,
            'num_results': 100
        }
        self.headers = self.get_headers()
    # For header management
    def get_headers(self)->Dict[str, List[Dict[str, str]]]:
        """Returns a JSON object containing valid headers"""
        try:
            url_safe_query = urlencode(self.api_key)
            r = httpx.get(f'http://headers.scrapeops.io/v1/browser-headers?{url_safe_query}', follow_redirects=True)
            logger.info("Successfully fetched valid headers")
        except Exception as e:
            # If no header found then can't process the request
            logger.critical("Could not fetch valid headers\n%s" % str(e))
            raise Exception
        json_response = r.json()
        return json_response.get('result', [])
    
    @staticmethod
    def get_random_header(header_list) -> Dict[str, str]:
        """Returns a random header from the list of valid headers"""
        random_index = random.randint(0, len(header_list) - 1)
        return header_list[random_index] 

    # For proxy management
    @staticmethod
    def construct_proxy_url(proxy: Dict[str, str])->str:
        """
        Constructs a valid proxy url string from proxy credentials\n
        Expected format :\n ```
        {
            'user': proxy_username,
            'password': proxy_password,
            'host': host,
            'port': port
        }
        ```\n
        Expected output : ```proxy_username:proxy_password@host:port```
        """
        return f"{proxy['user']}:{proxy['password']}@{proxy['host']}:{proxy['port']}"
    
    async def init_proxy_pool(self)->None:
        """Initializes the proxy pool"""
        # Strict check the availability of proxies
        if self.proxies: 
            for proxy in self.proxies:
                # Construct proxy URL
                proxy_url = ProxyManager.construct_proxy_url(proxy)
                # Add to client session manager
                self.clients[proxy_url] = httpx.AsyncClient(proxy={"all://": proxy_url}, follow_redirects=True)
            logger.info("Initialized the proxy pool !")
        else:
            logger.warning("Usage of proxies have been declined by the user !")

    async def close_pool(self):
        for client in self.clients.values():
            await client.aclose()

    def fetch_client(self):
        client = random.choice()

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
        
class LinkedinScraper:
    """Linkedin profile scraper that supports bulk processing"""
    def __init__(self, config: SearchConfig):
        # For search configuration
        self.config = config
        # For proxy management
        self.proxy_manager = ProxyManager(proxy_list=config.proxy_list)
        # For database management
        self.db_manager = DatabaseManager()
        # For results queue
        self.results_queue = Queue()
        # Unique sesion id
        self.session_id = datetime.now().strftime("%Y%m%d_%I%M%S")
        # Optimized Header
        self.headers = httpx.Headers(self.get_valid_header())
    
    def get_valid_header(self, api_key = SCRAPEOPS_API_KEY):
        """Returns a valid header"""
        # Get a list of valid headers
        response = httpx.get('http://headers.scrapeops.io/v1/browser-headers?api_key=' + api_key, follow_redirects=True)
        json_response = response.json()
        headers =  json_response.get('result', [])
        # Select a random header from the list
        random_index = random.randint(0, len(headers) - 1)
        return headers[random_index]


    
    def construct_search_query(self):
        """Constructs search queries"""
        queries = [] # List to store different variants of queries
        base_site = "site:linkedin.com/in/" # Search for private profiles
        # Hold various query chunks
        query_chunks = [base_site]

        # For job title
        if self.config.job_title:
            query_chunks.append(f'"{self.config.job_title}"') # enforce matching
        # For skills
        if self.config.skills:
            # If there is a single skill i.e. len(skills tag) == 1
            if len(self.config.skills) == 1:
                query_chunks.append(f'"{self.config.skill[0]}"')
            else:
                # For multiple skills - "Python" OR "C++" OR ...
                top_skills = " OR ".join([f'"{skill}"' for skill in self.config.skills])
                query_chunks.append(top_skills)
        # For location
        if self.config.location:
            query_chunks.appen(f'"{self.config.location}"')
        # For target company
        if self.config.target_company:
            query_chunks.append(f'"{self.config.target_company}"')
        #######################################################
        'Get the primary comprehensive query'
        primary_query = ' '.join(filter(None, query_chunks))
        #######################################################
        # Add to the query list
        queries.append(primary_query)
        
        # Alternative focused queries
        #######################################################
        ## 1. Job Title + Company (Current Employees)
        if self.config.job_title and self.config.target_company:
            queries.append(f'{base_site} "{self.config.job_title} {self.config.target_company}" current')
        ## 2. Top Skills + Location
        if self.config.skills and self.config.location:
            top_skills = ' '.join([f'"{skill}"' for skill in self.config.skills])
            queries.append(f'{base_site} "{top_skills}" "{self.config.location}"')
        ## 3. Job Title + Location
        if self.config.job_title and self.config.location:
            queries.append(f'{base_site} "{self.config.job_title}" "{self.config.location}"')
        
        ## 4. Skill-Focused (Top 3 Skills Only)
        # Individual searches for each skill and location
        if self.config.skills:
            for skill in self.config.skills[:3]:
                skill_focused_query = f'{base_site} "{skill}"'
                # Optionally check for location
                if self.config.location:
                    skill_focused_query += f' "{self.config.location}"'
                queries.append(skill_focused_query)
        
        # Other two alternative queries are of no use to us !!
        #######################################################
        return list(set(queries)) # Security check for duplicate queries

    def search_google(self, query: str, page: int = 0):
        """Search google results page by page"""
        try:
            # By default, Google search results are set to display 10 results per page for most users.
            start_index = page * 10
            target_url = f"https://www.google.com/search?q={quote_plus(query)}&start={start_index}&num=10"

            # Proxy management
            if self.config.proxies_enabled and self.config.proxy_list:
                proxy = self.fetch_proxy(self.config.proxy_list)
                proxy_settings = {
                    'http://': f'http://{proxy}',
                    'https://': 'https://{proxy}',
                }
        except Exception as e:
            pass
    
        

'''     
INSERT INTO profiles (url, title, snippet, search_query, page_number, name, location, company, url_hash) VALUES ('http', 'halo', 'abc is this side', 'search linkedin fool', 1, 'a', 'b', 'c', 'd');

          [
                ('Accept','text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,image/apng,*/*;q=0.8,application/signed-exchange;v=b3;q=0.7'),
                ('Accept-Encoding', 'gzip, deflate, br, zstd'),
                ('Accept-Language', 'en-US,en;q=0.9'),
                ('Connection', 'keep-alive'),
                ('sec-ch-ua', None) # Not initialized
                ('sec-ch-ua-mobile', None) # Not initialized
                ('sec-ch-ua-platform', None) # Not initialized
                ('Sec-Fetch-Dest', 'iframe'),
                ('Sec-Fetch-Mode', 'navigate'),
                ('Sec-Fetch-Site', 'cross-site'),
                ('sec-fetch-storage-access', 'active')
                ('Cache-Control', 'max-age=0')
                ('Upgrade-Insecure-Requests', '1'),
                ('User-Agent', None) # Not initialized
            ]
'''
async def main():
    pm = ProxyManager()
    await pm.init_proxy_pool()
asyncio.run(main())