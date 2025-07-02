import aiohttp
import logging
import os
import httpx
import sys
from dataclasses import dataclass, field
from typing import Dict, List, Optional
from enum import Enum
import threading
import urllib
import random
from concurrent.futures import ThreadPoolExecutor
import time

curr_dir = os.path.dirname(os.path.abspath(__file__))
parent_dir = os.path.dirname(curr_dir)
sys.path.append(parent_dir)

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
logger = logging.getLogger('proxy_manager')

class ProxyStatus(Enum):
    """Tracks and manages the status of proxies"""
    ACTIVE = "active"
    BANNED = "banned"
    COOLDOWN = "cooldown"
    FAILED = "failed"
    REVIVING = "reviving"

@dataclass
class Proxy:
    host: str
    port: str
    username: Optional[str] = None
    password: Optional[int] = None
    status: ProxyStatus = ProxyStatus.ACTIVE # Initially set the status of proxy to active
    last_used: float = field(default_factory=time.time)
    success_count: int = 0
    failure_count: int = 0
    banned_until: Optional[float] = None
    cool_down_until: Optional[float] = None
    rate_limit_count: int = 0
    rate_limit_reset: float = field(default_factory=time.time) # Pass function reference to be called for each instance
    response_times: List[float] = field(default_factory=list) # Store response times of proxies
    protocol: str = "http"
    auth: Optional[Dict[str, str]] = None

    def __post_init__(self):
        if not self.response_times:
            self.response_times = []

    @property # For dynamic computation
    def get_url(self):
        """Returns the url of the proxy **excluding the protocol**"""
        if self.username and self.password:
            return f"{self.username}:{self.password}@{self.host}:{self.port}"
        return f"{self.host}:{self.port}"
    
    @property
    def is_available(self)->bool:
        """Checks if the proxy is available for use i.e. ```ACTIVE``` or ```REVIVING``` status"""
        current_time = time.time()
        # Check if the proxy is BANNED
        if self.status == ProxyStatus.BANNED and self.banned_until:
            # Check if the proxy's BAN time is still prevalent
            if self.banned_until > current_time:
                return False
            else:
                # Reset the proxy status
                self.status = ProxyStatus.ACTIVE
                self.banned_until = None
        # Check if the proxy is in reviving state
        elif self.status == ProxyStatus.COOLDOWN and self.cool_down_until:
            # Check for cooldown time 
            if self.cool_down_until > current_time:
                return False
            else:
                # Reset the proxy status
                self.status = ProxyStatus.ACTIVE
                self.cool_down_until = None
        return self.status in [ProxyStatus.ACTIVE, ProxyStatus.REVIVING]
    
    def add_response_time(self, response_time: float):
        """Add response time and limit to last 20 entries only"""
        self.response_times.append(response_time)
        # Check if the response times container hold more than 20 entries, then trim least recent times accordingly 
        if len(self.response_times) > 20:
            self.response_times = self.response_times[-20:]

    @property
    def average_response_time(self)->float:
        """Returns the average response time of the proxy\n
        <b>Note:</b> The response time is based on calculation performed on the last 10 reported response times."""
        if not self.response_times:
            return float('inf')
        # Calculate the average of last 10 response times
        return sum(self.response_times[-10:])/len(self.response_times[-10:])
    

class ProxyManager:
    """Manages proxy pool and related operations"""
    def __init__(
            self, 
            proxy_list: List[Dict[str, str]],  rate_limit_per_minute: int = 50,
            max_failures: int = 5,
            cooldown_duration: int = 300,
            ban_duration: int = 1800,
            revival_check_interval = 600,
            health_check_url: str = "http://httpbin.org/ip",
            timeout: int = 10,
        ):
        self.proxies: List[Proxy] = []
        self.rate_limit_per_minute: int = rate_limit_per_minute
        self.max_failures: int = max_failures
        self.cooldown_duration: int = cooldown_duration
        self.ban_duration: int = ban_duration
        self.revival_check_interval: int = revival_check_interval
        self.health_check_url: str = health_check_url
        self.timeout = timeout
        self.api_key: Dict[str, str] = {
            'api_key': settings.settings.scrapeops_api_key,
            'num_results': 100
        }
        # Initalize headers
        self._headers = self._get_headers()

        # For thread safety
        self._lock = threading.Lock()

        # Initialize proxies
        self._initialize_proxies(proxy_list=proxy_list)


        # For multi-processing tasks
        self._is_running = True # Used as a flag to indicate whether or not to run background process threads
        self._executor = ThreadPoolExecutor(max_workers=10)


    # For header management
    def _get_headers(self)->Dict[str, List[Dict[str, str]]]:
        """Returns a JSON object containing valid headers"""
        try:
            url_safe_query = urllib.parse.urlencode(self.api_key)
            r = httpx.get(f'http://headers.scrapeops.io/v1/browser-headers?{url_safe_query}', follow_redirects=True)
            logger.info("Successfully fetched valid headers")
        except Exception as e:
            # If no header found then can't process the request
            logger.critical("Could not fetch valid headers\n%s" % str(e))
            raise Exception
        json_response = r.json()
        return json_response.get('result', [])
    
    @staticmethod
    def _get_random_header(header_list) -> Dict[str, str]:
        """Returns a random header from the list of valid headers"""
        random_index = random.randint(0, len(header_list) - 1)
        return header_list[random_index]
    
    # Proxy Management
    def _initialize_proxies(self, proxy_list: List[Dict[str, str]])->None:
        """Initialized a list of proxies from the list of inputted proxy credentials"""
        for proxy in proxy_list:
            try:
                # Extract credentials
                username = proxy.get("username", None)
                password = proxy.get("password", None)
                host = proxy['host']
                port = proxy['port']
                # Create a proxy object
                p = Proxy(host = host, port = port, username = username, password = password)
                self.proxies.append(p)
            except Exception as e:
                logger.warning(str(e))
        
        logger.info("Initialized %s out of %s proxies !" % (len(self.proxies), len(proxy_list)))
    
    def get_proxy(self, prefered_fast = False)->Optional[List[Proxy]]:
        """Get available proxies out of list of input proxies"""
        # Use thread lock (mutex to prevent concurrent conflicts leading to race condition)
        with self._lock:
            # Get a list of available proxies (ACTIVE or REVIVING)
            available_proxies = [p for p in self.proxies if p.is_available]

            if not available_proxies:
                logger.warning("No proxy is available !")
                return None
            
            # Assuming we got a list of proxies, now we have to filter by rate_limit (Must parameter)
            rate_limited_proxies = []

            current_time = time.time()
            for proxy in available_proxies:
                # Check if there is a need to reset the rate limit
                if current_time - proxy.rate_limit_reset > 60:
                    proxy.rate_limit_count = 0
                    proxy.rate_limit_reset = current_time
                # Check if the rate limit of the proxy has exceeded the constrainted rate limit / minute
                if proxy.rate_limit_count < self.rate_limit_per_minute:
                    rate_limited_proxies.append(proxy)
            # If all the proxies have exceeded their rate limit
            if not rate_limited_proxies:
                logger.warning("All the proxies have exceed their specified rate !")
                return None
            # If the user wants proxies with less average response time
            if prefered_fast:
                rate_limited_proxies.sort(key = lambda proxy: proxy.average_response_time)
            else:
                # Shuffle the rate_limited_proxies
                random.shuffle(rate_limited_proxies)
            # Select a random proxy out of the deck
            selected_proxy = random.choice(rate_limited_proxies)
            # Update it's attributes
            selected_proxy.rate_limit_count += 1
            selected_proxy.last_used = current_time
            logger.info("Successfuly got the proxy with credentials\n%s" % selected_proxy)
            return selected_proxy
                
    def mark_proxy_failure(self, proxy: Proxy, error: Exception)->None:
        """Marks proxy as failed and implements a BAN/COOLDOWN depending on the need"""
        with self._lock:
            # Increment the failure count of the proxy
            proxy.failure_count += 1
            # Get the current time
            current_time = time.time()
            # Check for proxy status
            if proxy.failure_count > self.max_failures:
                # Apply a BAN penalty
                proxy.status = ProxyStatus.BANNED
                proxy.banned_until = current_time + self.ban_duration
                logger.warning("Proxy %s:%s banned for %s seconds after %s failures !" %(proxy.host, proxy.port, proxy.banned_until, proxy.failure_count))
            else:
                # Apply a COOLDOWN penalty
                proxy.status = ProxyStatus.COOLDOWN
                proxy.cool_down_until = current_time + self.cooldown_duration
                logger.warning("Proxy %s:%s set to COOLDOWN for %s seconds" %(proxy.host, proxy.port, proxy.cool_down_until))
            logger.info("Proxy marked as failed for the error %s" % str(error))
    

    def mark_proxy_successfull(self, proxy: Proxy, response_time: float):
        """Marks proxy as successfull"""
        with self._lock:
            proxy.success_count += 1
            # Reduce the failure count by '1' while making sure that the count always remains to be positive
            proxy.failure_count = max(0, proxy.failure_count-1)
            proxy.status = ProxyStatus.ACTIVE
            proxy.add_response_time(response_time)
            logger.info("Marked %s:%s proxy as successfull !" %(proxy.host, proxy.port))
    
    async def _run_proxy_health_checkup(self, proxy: Proxy):
        """Runs proxy health checkup"""
        try:
            # Instantiate a connector
            connector = aiohttp.TCPConnector(verify_ssl=False, ssl=False)
            timeout = aiohttp.ClientTimeout(total = self.timeout)
            # Get a random header
            header = ProxyManager._get_random_header(self._headers)
            # Create a client session (Context-managed)
            async with aiohttp.ClientSession(connector=connector, timeout=timeout, headers=header) as session:
                if proxy.auth:
                    proxy_auth = aiohttp.BasicAuth(proxy.auth['username'], proxy.auth['password'])
                else:
                    proxy_auth = None
                # Mark the start of the session
                start_time = time.time()
                # Create a aiohttp request
                async with session.get(url = self.health_check_url, allow_redirects=True, proxy=proxy.get_url, proxy_auth=proxy_auth) as response:
                    end_time = time.time()
                    response_time = end_time - start_time
                    data = await response.json()
                    logger.info("Headers from response : %s" % response.request_info.headers)
                    logger.info("Data from response : %s" % data)
                    if response.status == 200:
                        proxy.add_response_time(response_time)
                        return True
                    else:
                        logger.warning("Health check on proxy %s:%s failed as the status code was not 200 OK!" % (proxy.host, proxy.port))
                        return False

        except Exception as e:
            logger.warning("Health check on proxy %s:%s failed due to exception : %s !" % (proxy.host, proxy.port, str(e)))
            return False
     
    async def _run_proxy_revival_task(self):
        pass

async def main():
    pm = ProxyManager(
        proxy_list=[
            {"host": "23.45.67.89", "port": 8080},
            {"host": "52.14.23.56", "port": 3128},
            {"host": "104.244.42.193", "port": 8080},
            {"host": "34.200.123.45", "port": 8000},
            {"host": "192.0.2.44", "port": 8081}
        ]
    )





    pm.get_proxy()






    