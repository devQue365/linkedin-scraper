import asyncio
import aiohttp
import logging
import os
import httpx
import sys
from dataclasses import dataclass, field
from typing import Dict, List, Optional, NoReturn, Any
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
    format = "%(asctime)s-%(levelname)s-%(funcName)s-%(lineno)d-%(message)s from %(name)s\n\n",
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
    port: int
    username: Optional[str] = None
    password: Optional[str] = None
    protocol: str = "http"
    status: ProxyStatus = ProxyStatus.ACTIVE # Initially set the status of proxy to active
    last_used: float = field(default_factory=time.time)
    success_count: int = 0
    failure_count: int = 0
    banned_until: Optional[float] = None
    cooldown_until: Optional[float] = None
    rate_limit_count: int = 0
    rate_limit_reset: float = field(default_factory=time.time) # Pass function reference to be called for each instance
    response_times: List[float] = field(default_factory=list) # Store response times of proxies
    protocol: str = "http"
    auth: Optional[Dict[str, str]] = None

    def __post_init__(self):
        if not self.response_times:
            self.response_times = []
    @property
    def get_url(self)->str:
        """Returns the url of the proxy **including the protocol**"""
        if self.username and self.password:
            return f"{self.protocol}://{self.username}:{self.password}@{self.host}:{self.port}"
        return f"{self.protocol}://{self.host}:{self.port}"
    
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
        elif self.status == ProxyStatus.COOLDOWN and self.cooldown_until:
            # Check for cooldown time 
            if self.cooldown_until > current_time:
                return False
            else:
                # Reset the proxy status
                self.status = ProxyStatus.ACTIVE
                self.cooldown_until = None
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
            return 0.0
        # Calculate the average of last 10 response times
        return sum(self.response_times[-10:])/len(self.response_times[-10:])
    

class ProxyManager:
    """Manages proxy pool and related operations"""
    def __init__(
            self, 
            proxy_list: List[Dict[str, Any]],  
            rate_limit_per_minute: int = 50,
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

        # For thread safety
        self._lock = asyncio.Lock()
        self._shutdown = asyncio.Event()
        # Initialize proxies
        self._initialize_proxies(proxy_list=proxy_list)

        # Initalize headers
        self._headers = self._get_headers()


        # For multi-processing tasks
        self._is_running = True # Used as a flag to indicate whether or not to run background process threads
        self._executor = ThreadPoolExecutor(max_workers=10)
        self._run_background_tasks()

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
                port: int = proxy['port']
                # Create a proxy object
                p = Proxy(host = host, port = port, username = username, password = password)
                # Set auth if username and password are provided
                if username and password:
                    p.auth = {"username": username, "password": password}
                self.proxies.append(p)
            except Exception as e:
                logger.warning(str(e))
        
        logger.info("Initialized %s out of %s proxies !" % (len(self.proxies), len(proxy_list)))
    
    # Background tasks (Carried out by threads running in the background)
    def _run_background_tasks(self)->None:
        """Runs background tasks, carried out by worker threads"""
        def perform_revival():
            """Performs revival operation"""
            while self._is_running:
                try:
                    # Perform revival operation
                    asyncio.run(self._run_revival_task())
                except Exception as e:
                    logger.error("Failed to run revival task => %s" % str(e))
                time.sleep(self.revival_check_interval)
                
        self._executor.submit(perform_revival)


    def get_proxy(self, prefered_fast: bool = False)->Optional[Proxy]:
        """Get an available proxy from proxy pool"""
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
                if current_time - proxy.rate_limit_reset >= 60:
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
                rate_limited_proxies.sort(key = lambda proxy: proxy.average_response_time or float('inf'))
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
                
    def mark_proxy_failure(self, proxy: Proxy, error: str = "")->None:
        """Marks proxy as failed and implements a BAN/COOLDOWN depending on the need"""
        with self._lock:
            # Increment the failure count of the proxy
            proxy.failure_count += 1
            # Get the current time
            current_time = time.time()
            # Check for proxy status
            if proxy.failure_count >= self.max_failures:
                # Apply a BAN penalty
                proxy.status = ProxyStatus.BANNED
                proxy.banned_until = current_time + self.ban_duration
                logger.warning("Proxy %s:%s banned after %s failures !" %(proxy.host, proxy.port, proxy.failure_count))
            else:
                # Apply a COOLDOWN penalty
                proxy.status = ProxyStatus.COOLDOWN
                proxy.cooldown_until = current_time + self.cooldown_duration
                logger.warning("Proxy %s:%s set to COOLDOWN for %s seconds" %(proxy.host, proxy.port, proxy.cooldown_until))
            logger.info(f"Proxy marked as failed for the error {error}" )
    

    def mark_proxy_successfull(self, proxy: Proxy, response_time: float):
        """Marks proxy as successfull"""
        with self._lock:
            proxy.success_count += 1
            # Reduce the failure count by '1' while making sure that the count always remains to be positive
            proxy.failure_count = max(0, proxy.failure_count - 1)
            proxy.status = ProxyStatus.ACTIVE
            proxy.add_response_time(response_time)
            logger.info("Marked %s:%s proxy as successfull !" %(proxy.host, proxy.port))
    
    async def _run_revival_task(self)->NoReturn:
        """Runs proxy revival task and revives if qualified"""
        # We'll only look for the banned proxies
        banned_proxies = [proxy for proxy in self.proxies if proxy.status == ProxyStatus.BANNED]
        # If there is no BANNED proxy, simply terminate the process and save CPU cycles
        if not banned_proxies:
            return
        logger.info(f"Running proxy revival process for {len(banned_proxies)} banned proxies ...")
        # Iterate through each of the proxies in asynchronous way
        for proxy in banned_proxies:
            try:
                # Temporarily mark the status of proxy to REVIVING
                proxy.status = ProxyStatus.REVIVING
                # Perform a health checkup and evaluate accordingly !
                if await self._run_proxy_health_checkup(proxy):
                    with self._lock:
                        # Reset the proxy
                        proxy.status = ProxyStatus.ACTIVE
                        proxy.failure_count = 0
                        proxy.banned_until = None
                        logger.info("Proxy %s : %s is revived and unblocked successfully !" % (proxy.host, proxy.port))
                else:
                    with self._lock:
                        # Impose BANNED penalty again
                        proxy.status = ProxyStatus.BANNED
                        proxy.banned_until = time.time() + self.ban_duration
                        logger.info("Proxy %s : %s could not be revived and is banned for %s seconds !" % (proxy.host, proxy.port, proxy.banned_until))
            except Exception as e:
                with self._lock:
                    proxy.status = ProxyStatus.BANNED
                    proxy.banned_until = time.time() + self.ban_duration
                logger.warning("Error while reviving proxy %s : %s => %s" % (proxy.host, proxy.port, str(e)))

    async def _run_proxy_health_checkup(self, proxy: Proxy)->bool:
        """Runs proxy health checkup"""
        try:
            # Instantiate a connector
            connector = aiohttp.TCPConnector()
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
                    if response.status == 200:
                        proxy.add_response_time(response_time)
                        return True
                    else:
                        logger.warning("Health check on proxy %s:%s failed as the status code was not 200 OK!" % (proxy.host, proxy.port))
                        return False

        except Exception as e:
            logger.warning("Health check on proxy %s:%s failed due to exception : %s !" % (proxy.host, proxy.port, str(e)))
            return False
    async def make_request(
            self,
            target_url: str,
            http_method: str = "GET",
            data: Optional[Any]= None, # Request body data
            prefered_fast: bool = False,
            max_retries: int = 3
    )->Dict[str, Any]:
        """Makes HTTP request to the target url with complete implicit session management"""
        
        for count in range(max_retries):
            # Get a proxy from the proxy pool
            proxy = self.get_proxy(prefered_fast=prefered_fast)
            # If no proxy found => Retry !
            if not proxy:
                await asyncio.sleep(1)
                continue
            try:
                # Define a aiohttp session with the necessary credentials
                connector = aiohttp.TCPConnector()
                timeout = aiohttp.ClientTimeout(total = self.timeout)
                # Get a random header
                header = ProxyManager._get_random_header(self._headers)
                print(f"Header used is {header}")
                async with aiohttp.ClientSession(connector=connector, timeout=timeout, headers=header) as session:
                    if proxy.auth:
                        proxy_auth = aiohttp.BasicAuth(proxy.auth['username'], proxy.auth['password'])
                    else:
                        proxy_auth = None
                    # Mark the start of the session
                    start_time = time.time()
                    # Create a aiohttp request
                    async with session.request(url = target_url, method=http_method, data=data, allow_redirects=True, proxy=proxy.get_url, proxy_auth=proxy_auth) as response:
                        end_time = time.time()
                        response_time = end_time - start_time
                        response_data = await response.text()
                        logger.info("Data from response : %s" % response_data)

                        if response.status < 400:
                            # Mark proxy as successful 
                            self.mark_proxy_successfull(proxy, response_time)
                            logger.info("Successfully got the response from the http reqeust !")
                            return {
                                "success": True,
                                "status": response.status,
                                "data": response_data,
                            }
                        else:
                            # Mark proxy as failed
                            self.mark_proxy_failure(proxy, error = f"HTTP_status_code_{response.status}")
                            logger.warning(f"Failed to make request => Encountered status code : {response.status}")
                            if count == max_retries - 1 :
                                return {
                                    "success": False,
                                    "status": response.status,
                                    "data": response_data if response_data else ""
                                }

            except Exception as e:
                # Mark proxy as failed
                print("Got exception",str(e))
                self.mark_proxy_failure(proxy, str(e))
                logger.error(f"Failed to get the response due to problem => {response_data}")
                if count == max_retries - 1:
                    return {
                        "success": False,
                        "exception_": str(e)
                    }
        logger.error("Maximum retries exceeded, The system failed !!!!")
        return {
            "exception_": "max retries exceeded ..."
        }
                            


    
    def shutdown(self)->None:
        """Shutdown the ProxyManager"""
        self._is_running = False # Mark an end to background tasks
        self._executor.shutdown(wait = True) # Shutdown the executor object
        logger.info("ProxyManager shutdown successfull !")


async def main():

        # proxy_list=[
        #     {
        #         'host':'46.203.169.162',
        #         'port':12323,
        #         'username':'thenycg',
        #         'password':'thenycg1022' 
        #     }

    proxy_list = [
    {'host': '103.171.241.50', 'port': 3131},
    {'host': '178.72.89.106', 'port': 8080},
    {'host': '151.233.52.60', 'port': 8080},
    {'host': '206.189.134.250', 'port': 3128},
    {'host': '103.165.156.148', 'port': 8090},
    {'host': '160.22.198.4', 'port': 8082},
    {'host': '181.119.93.90', 'port': 999},
    {'host': '103.183.19.34', 'port': 3128},
    {'host': '51.254.132.238', 'port': 80},
    {'host': '202.94.145.6', 'port': 80},
    {'host': '72.205.115.199', 'port': 3128},
    {'host': '185.132.133.91', 'port': 80},
    {'host': '119.110.233.203', 'port': 3129},
    {'host': '144.126.229.211', 'port': 3128},
    {'host': '92.67.186.210', 'port': 80},
    {'host': '185.201.118.100', 'port': 53281},
    {'host': '116.111.112.65', 'port': 16000},
    {'host': '45.157.148.201', 'port': 8080},
    {'host': '108.141.130.146', 'port': 80},
    {'host': '103.154.178.106', 'port': 8080},
    {'host': '186.231.33.58', 'port': 61804},
    {'host': '102.182.143.186', 'port': 8080},
    {'host': '85.17.254.222', 'port': 3128},
    {'host': '130.61.139.145', 'port': 3128},
    {'host': '175.158.63.166', 'port': 1111},
    {'host': '36.95.61.186', 'port': 8080},
    {'host': '103.166.213.122', 'port': 8082},
    {'host': '95.158.15.161', 'port': 8080},
]
    pm = ProxyManager(
        proxy_list=proxy_list,
        rate_limit_per_minute=30,
        cooldown_duration=60,
        ban_duration=300,
        max_failures=3,
        revival_check_interval=120
    )

    try:
        test_urls = [
            "https://www.google.co.in/"
        ]
        for _ in range(10):
            url = test_urls[0]
            # output = pm.get_proxy()
            output = await pm.make_request(target_url=url)
            if(output["success"]):
                print("Successfull !")
            else:
                print("Not successfull !")
            await asyncio.sleep(1)

    finally:
        pm.shutdown()


if __name__ == '__main__':
    asyncio.run(main())


'''
{'sec-ch-ua': '"Google Chrome";v="131", "Chromium";v="131", "Not_A Brand";v="24"', 'sec-ch-ua-mobile': '?0', 'sec-ch-ua-platform': '"macOS"', 'upgrade-insecure-requests': '1', 'user-agent': 'Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36', 'accept': 'text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,image/apng,*/*;q=0.8,application/signed-exchange;v=b3;q=0.7', 'sec-fetch-site': 'same-site', 'sec-fetch-mode': 'navigate', 'sec-fetch-user': '?1', 'sec-fetch-dest': 'document', 'accept-encoding': 'gzip, deflate, br, zstd', 'accept-language': 'en-US', 'dnt': '1'}
'''

    