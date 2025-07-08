import asyncio
import aiohttp
from datetime import datetime
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
plt.ion()
from matplotlib_inline.backend_inline import set_matplotlib_formats
import httpx
import logging
import random
import urllib
from enum import Enum
from dataclasses import dataclass, field
from typing import Optional, Dict, Tuple, List, Any, NoReturn
from collections import deque
import time
from contextlib import suppress

import sys
import os
########################################################
"""To import extrenal sibling modules"""
curr_dir = os.path.dirname(os.path.abspath(__file__))
parent_dir = os.path.dirname(curr_dir)
# Add to system path
sys.path.append(parent_dir)
########################################################

import settings

# Instantiate logger 
logging.basicConfig(level = logging.INFO, format = "%(asctime)s - %(module)s - %(funcName)s - %(lineno)d - %(message)s", datefmt = "%d/%m/%Y %I:%M:%S %p", handlers=[logging.StreamHandler(), logging.FileHandler(filename = "app/ProxyManager/proxy_manager_logs.log", mode='w', encoding='utf-8')])
logger = logging.getLogger("__ProxyManager__")

class Colors:
    DEFAULT = "\033[0m"
    ERROR = "\033[1m\033[31m"
    SUCCESS = "\033[1m\033[32m"
    NOTE = "\033[1m\033[35m"
    EXCLUSIVE = "\033[1m\033[33m"
# Enumerated Constants (Clean definition of name value pairs)
class ProxyStatus:
    """Clean definition of different proxy status"""
    ACTIVE = "active"
    REVIVING = "reviving"
    COOLDOWN = "cooldown"
    BANNED = "banned"


# Proxy Class Definition
@dataclass
class Proxy:
    """Represents proxy object and it's diverse metadata"""
    # Credentials (Mandatory and Defaults)
    host: str
    port: int
    username: Optional[str] = None
    password: Optional[str] = None
    protocol: str = "http"
    status: ProxyStatus = ProxyStatus.ACTIVE
    # Hit/Miss Counts
    success_counts: int = 0
    failure_counts: int = 0
    consecutive_failure: int = 0
    # Durations
    cooldown_until: Optional[float] = None
    banned_until: Optional[float] = None
    # Rate Limiting
    rate_limiting_window: deque = field(default_factory = lambda: deque(maxlen=100))
    response_times: deque = field(default_factory = lambda: deque(maxlen = 20))
    # Tracking members
    last_used: float = field(default_factory = time.time) # Here, we will be passing a reference
    last_success: Optional[float] = None

    def __post_init__(self)->NoReturn:
        self.__validate_proxy
    
    @property
    def __validate_proxy(self)->NoReturn:
        """Validates the proxy configuration"""
        if not isinstance(self.host, str) or not self.host.strip():
            raise ValueError("Proxy host must be a non empty string")
        if not isinstance(self.port, int) or not self.port in range(1, 65536):
            raise ValueError("Proxy port must be an integer between 1 to 65535")
        if self.protocol not in ("http", "https", "socks4", "socks5"):
            raise ValueError("Protocol must be one in (\"http\", \"https\", \"socks4\", \"socks5\")")
        # For optional parameters
        if self.username and not isinstance(self.username, str):
            raise ValueError("Username must be a string if provided") 
        if self.password and not isinstance(self.password, str):
            raise ValueError("Password must be a string if provided")
    @property
    def _url(self)->str:
        """Dynamically computes the url of the proxy"""
        if self._auth:
            return f"{self.protocol}://{self.username}:{self.password}@{self.host}:{self.port}"
        return f"{self.protocol}://{self.host}:{self.port}"
    
    @property
    def _auth(self)->bool:
        return bool(self.username and self.password)
    @property
    def _is_available(self)->bool:
        """Checks if the proxy is available or not"""
        # Get the current time
        current_time = time.time()
        
        # Check whether the proxy is in COOLDOWN or BANNED state
        if self.status == ProxyStatus.BANNED and self.banned_until:
            if current_time > self.banned_until:
                # Reset the proxy
                self.status = ProxyStatus.ACTIVE
                self.banned_until = None
            else:
                return False
        elif self.status == ProxyStatus.COOLDOWN and self.cooldown_until:
            if current_time > self.cooldown_until:
                # Reset the proxy
                self.status = ProxyStatus.ACTIVE
                self.cooldown_until = None
            else:
                return False
        # If the proxy is neither in BANNED nor in COOLDOWN state then verify it is active | reviving
        return self.status in (ProxyStatus.ACTIVE, ProxyStatus.REVIVING)
    
    @property
    def _get_success_rate(self)->float:
        """Returns the success rate of the proxy"""
        total_request_count = self.success_counts + self.failure_counts
        return ((self.success_counts/total_request_count) * 100) if total_request_count > 0 else 0.0
    @property
    def _get_failure_rate(self)->float:
        """Returns the failure rate of the proxy"""
        total_request_count = self.success_counts + self.failure_counts
        return ((self.failure_counts/total_request_count) * 100) if total_request_count > 0 else 0.0
    @property
    def get_average_response_time(self)->float:
        """Returns the average response time of the proxy"""
        # If not even a single response time reported
        if not self.response_times:
            return float('inf')
        return sum(self.response_times)/len(self.response_times)
    
    def add_response_time(self, response_time)->NoReturn:
        """Report response times to the sliding window"""
        self.response_times.append(response_time)


    def is_request_capable(self, rate_limit: int = 60)->bool:
        """Checks whether the proxy is capable of making requests while considering the rate limit"""
        # Check for the avialability of proxy
        if not self._is_available:
            return False
        # Get the current time
        current_time = time.time()
        # Consider the rate limit window and the specified rate limit
        # Pop the older request timestamps from the rate limit window
        while self.rate_limiting_window and self.rate_limiting_window[0] < current_time - 60: 
            self.rate_limiting_window.popleft()
        # Final check with respect to the user specified rate limit
        return len(self.rate_limiting_window) < rate_limit


    # Record successfull and failure events
    def record_request(self)->NoReturn:
        """Records proxy request"""
        current_time = time.time()
        self.last_used = current_time
        self.rate_limiting_window.append(current_time)


    def record_success(self, response_time: float)->NoReturn:
        """Record success of the proxy :)"""
        # Get the current time
        current_time = time.time()
        self.success_counts += 1
        self.consecutive_failure = 0
        self.add_response_time(response_time)
        self.status = ProxyStatus.ACTIVE
        self.last_success = current_time
    

    def record_failure(self, error: str = "NA")->NoReturn:
        """Record failure of the proxy :("""
        # Get the current time
        current_time = time.time()
        self.failure_counts += 1
        self.consecutive_failure += 1

        # Clear the response times if encountered max consecutive failures
        if self.consecutive_failure >= 3:
            self.response_times.clear()
    
    
    def __repr__(self):
        return f"{self._url}, {self.status}"


# Intelligent Asynchronous Proxy Management System
class ProxyManager:
    """Intelligent Async Enabled Proxy Manager Session\nThe default values represent the preferred maximum threshold to be applied. **However, the dynamic nature allows users to change the config of the manager according to their requirements :)**"""

    """### Proxy Manager Shared Resources ###"""

    __api_key: Dict[str, str] = {
        'api_key': settings.settings.scrapeops_api_key,
        'num_results': 100
    }

    @classmethod
    def __get_headers(cls)->Dict[str, List[Dict[str, str]]]:
        """Returns a JSON object containing valid headers"""
        try:
            url_safe_query = urllib.parse.urlencode(cls.__api_key)
            r = httpx.get(f'http://headers.scrapeops.io/v1/browser-headers?{url_safe_query}', follow_redirects=True)
            logger.info("Successfully fetched valid headers")
        except Exception as e:
            # If no header found then can't process the request
            logger.critical("Could not fetch valid headers\n%s" % str(e))
            raise Exception
        json_response = r.json()
        return json_response.get('result', [])
    

    ___headers: List[Dict[str, Any]] = [{"user-agent": "ProxyManager"}]

    def __init__(
            self,
            proxy_pool: List[Dict[str, Any]],
            cooldown_duration: int = 300, # (Preferred Threshold 5 minutes)
            ban_duration: int = 600, # (Preferred Threshold 10 minutes)
            max_retries: int = 3,
            max_consecutive_failures: int = 3,
            revival_check_interval: int = 300, # (Preferred Threshold 5 minutes)
            request_timeout: int = 10,
            session_timeout: int = 10,
            health_check_url: str = "http://httpbin.org/ip",
            rate_limit_per_minute: int = 60
    ):
        self.proxy_pool = proxy_pool
        self.rate_limit_per_minute = rate_limit_per_minute

        self.___headers = self.__get_headers()

        # Durations
        self.revival_check_interval = revival_check_interval
        self.cooldown_duration = cooldown_duration
        self.ban_duration = ban_duration
        # Attempts
        self.max_retries = max_retries
        self.max_consecutive_failures = max_consecutive_failures
        # Session Management
        self._session: Optional[aiohttp.ClientSession] = None
        self._session_created_at: Optional[float] = None
        # Timeouts
        self.request_timeout = request_timeout
        self.session_timeout = session_timeout
        self.health_check_url = health_check_url
        # Proxy Management
        self.proxies: List[Proxy] = []
        # Statistics
        self.__proxy_stats = {
            "total_requests": 0,
            "successfull_requests": 0,
            "failed_requests": 0,
            "proxies_baned": 0,
            "proxies_revived": 0
        }
        # Locking
        self._lock = asyncio.Lock()
        # Background Tasks
        self.bg_tasks: List[asyncio.Task] = []
        # Shutdown event
        self.shutdown = asyncio.Event()
        # Log starting event
        logger.info(f"{Colors.EXCLUSIVE}Starting ProxyManager Session ...{Colors.DEFAULT}")
        # Initialize proxies
        self._initialize_proxies(proxy_pool)


    def _initialize_proxies(self, proxy_pool: List[Dict[str, Any]]):
        """Initializes proxies based on the input pool"""
        try:
            for proxy in proxy_pool:
                # Get the mandatory credentials
                host = proxy['host']
                port = proxy['port']
                # Optional Parameters
                username = proxy.get("username", None)
                password = proxy.get("password", None)
                protocol = proxy.get("protocol", "http")
                # Create proxy object
                p = Proxy(
                    host = host,
                    port = port,
                    username = username,
                    password = password,
                    protocol = protocol
                )
                self.proxies.append(p)
        except Exception as e:
            logging.error(e)
            raise Exception
        
        # Check for the proxies instantiated
        if not self.proxies:
            logging.critical("No proxies fetched, check the proxy_pool and other configs for reference ...")
            raise ValueError("Invalid Proxy Pool !")
        logger.info(f"{Colors.SUCCESS}Initialized {len(self.proxies)} proxies successfully !{Colors.DEFAULT}")
        
    @staticmethod
    def _get_random_header(header_list) -> Dict[str, str]:
        """Returns a random header from the list of valid headers"""
        random_index = random.randint(0, len(header_list) - 1)
        return header_list[random_index]
    
    async def _run_background_tasks(self):
        """Runs background tasks"""
        # If in case the background tasks are aldready running => do nothing
        if self.bg_tasks:
            return
        self.bg_tasks = [
            asyncio.create_task(self._revival_worker()),
            asyncio.create_task(self._stats_worker()),
            asyncio.create_task(self._maintenance_worker())
        ]
        logger.info(f"{Colors.SUCCESS}Background tasks have started{Colors.DEFAULT}")
    
    async def _maintenance_worker(self):
        """Performs regular maintenance tasks per minute"""
        while not self.shutdown.is_set():
            try:
                # Perform regular maintenance @every 60 seconds
                await asyncio.sleep(60)
                if not self.shutdown.is_set():
                    await self._perform_maintenance()
            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.error(f"{Colors.ERROR}maintenance workers could not perform their task => Error ({e}){Colors.DEFAULT}")

    async def _perform_maintenance(self):
        """Perform maintenance"""
        # Update proxies and re-fresh session if needed
        async with self._lock:
            for proxy in self.proxies:
                proxy._is_available
            await self._ensure_session

    @property
    async def _ensure_session(self)->bool:
        """Ensures that we have a valid session"""
        # Get current time
        current_time = time.time()
        # Check whether to close the session and refresh it
        if not self._session or self._session.closed  or (self._session_created_at and current_time - self._session_created_at > self.session_timeout):
            # If the session exists, wait for it to close
            if self._session and not self._session.closed:
                await self._session.close()
            
            # For essential params of the pooled session
            tcp_connector = aiohttp.TCPConnector(
                ssl = False,
                use_dns_cache=True,
                ttl_dns_cache=300, # 5 minutes for Time To Live
                limit = 100, # 100 concurrent connections | 20 effectively
                limit_per_host=5, # 10 concurret connections per host
                enable_cleanup_closed=True # some SSL servers do not properly complete SSL shutdown process, in that case asyncio leaks ssl connections. If this parameter is set to True, aiohttp additionally aborts underlining transport after 2 seconds. It is off by default.
            )
            client_timeout = aiohttp.ClientTimeout(total=self.request_timeout)

            # Define a connection pool
            self._session = aiohttp.ClientSession(
                connector = tcp_connector,
                timeout= client_timeout
            )

            # Mark it as created
            self._session_created_at = current_time
    
    async def fetch_proxy(self, _optimal = False)->Optional[Proxy]:
        """Fetches proxy from the proxypool. If want proxy with least average response time then can set the flag ```_optimal = True```"""
        # To overcome the problems caused by concurrent access
        async with self._lock:
            # Get the available proxies
            available_proxies = [proxy for proxy in self.proxies if proxy.is_request_capable]
            # If none of the proxies found then stop the process and report
            if not available_proxies:
                logger.error(f"{Colors.ERROR}ProxyFetch: No request capable proxy in proxy pool{Colors.DEFAULT}")
                return None
            
            # If the user wants an optimal proxy
            if _optimal:
                # Only consider the proxies with response times
                optimal_proxies = [proxy for proxy in available_proxies if proxy.response_times]
                
                if not optimal_proxies:
                    random.shuffle(available_proxies)
                    selected_proxy = available_proxies[0]
                    # selected_proxy = random.choice(available_proxies)
                else:
                    selected_proxy = min(optimal_proxies, key = lambda proxy: proxy.get_average_response_time)
            else:
                random.shuffle(available_proxies)
                selected_proxy = random.choice(available_proxies)
        
            # Record request
            selected_proxy.record_request()
            logger.info(f"{Colors.SUCCESS}ProxyFetch: Fetched {selected_proxy._url} [_optimal = {_optimal}] {Colors.DEFAULT}")
            return selected_proxy

    async def _revival_worker(self):
        """Background task to check and revive proxies"""
        # Ensuring that the ProxyaManager is in active | working state
        while not self.shutdown.is_set():
            try:
                await self._revive_proxies()
                await asyncio.sleep(self.revival_check_interval)
            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.critical(f"REVIVAL_WORKER: Could not perform task due to error : {e}\nRetrying in 1 minute ...")
                await asyncio.sleep(60) # Retry again in 60 seconds


    async def _stats_worker(self):
        """Background task to get and log statistics"""
        while not self.shutdown.is_set():
            try:
                # Wait for 5 minutes
                await asyncio.sleep(300)
                # Again make sure that the manager is active
                if not self.shutdown.is_set():
                    self._log_statistics
            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.error(f"{Colors.ERROR}Stats worker could not perform their task => Error ({e}){Colors.DEFAULT}")
            
    async def apply_proxy_penalty(self, proxy: Proxy, error: str):
        """Applies appropriate penalty to the proxy"""
        try:
            # Record proxy as failed
            proxy.record_failure(error)
            current_time = time.time()

            # Check for consecutive failures
            if proxy.consecutive_failure >= self.max_consecutive_failures:
                # BAN the proxy
                proxy.status = ProxyStatus.BANNED
                proxy.banned_until = current_time + self.ban_duration
                # Reflect in stats
                self.__proxy_stats['failed_requests'] += 1
                logger.error(f"{Colors.ERROR}ProxyPenalty: Proxy {proxy._url} banned after {proxy.consecutive_failure} consecutive failures !{Colors.DEFAULT}")
            else:
                # Impose a COOLDOWN
                proxy.status = ProxyStatus.COOLDOWN
                proxy.cooldown_until = current_time + self.cooldown_duration
                logger.warning(f"{Colors.NOTE}ProxyPenalty: Imposed a cooldown on proxy {proxy._url} for {self.cooldown_duration} seconds ...{Colors.DEFAULT}")
        except Exception as e:
            logger.error(f"ProxyPenalty: Encountered error => {e}")


    async def _revive_proxies(self)->None:
        """Check banned proxies and try to revive them"""
        # Get the BANNED proxies
        banned_proxies = [proxy for proxy in self.proxies if proxy.status == ProxyStatus.BANNED]
        # Save CPU cycles and simply stop the process
        if not banned_proxies:
            logger.warning(f"{Colors.NOTE}REVIVAL: No banned proxies found !{Colors.DEFAULT}")
            return
        # Semaphore is set to 5 so that at a time only 5 coroutines could perform the process of UNBANNING the proxies and thus access this shared resource
        semaphore = asyncio.Semaphore(5)

        async def run_revival(proxy: Proxy):
            """Runs revival coroutine on each proxy"""
            async with semaphore:
                try:
                    # Temporarily mark the status of the proxy as REVIVING
                    proxy.status = ProxyStatus.REVIVING
                    if await self._run_health_checkup(proxy):
                        async with self._lock:
                            proxy.status = ProxyStatus.ACTIVE
                            proxy.consecutive_failure = 0
                            proxy.banned_until = None
                            self.__proxy_stats['proxies_revived'] += 1
                            logger.info(f"{Colors.SUCCESS}REVIVAL: Successfully revived {proxy._url} proxy")
                    else:
                        async with self._lock:
                            proxy.status = ProxyStatus.BANNED
                            proxy.banned_until = time.time() + self.ban_duration
                            logger.warning(f"{Colors.NOTE}REVIVAL: Could not revive proxy {proxy._url} ...{Colors.DEFAULT}")
                except Exception as e:
                    async with self._lock:
                        proxy.status = ProxyStatus.BANNED
                        proxy.banned_until = time.time() + self.ban_duration
                    logger.error(f"{Colors.ERROR}REVIVAL: Error reviving proxy {proxy._url} ... ERROR: {e}{Colors.DEFAULT}")

        # Gather all the tasks and run concurrently
        await asyncio.gather(*[run_revival(proxy) for proxy in banned_proxies], return_exceptions=True)
            

    async def _run_health_checkup(self, proxy: Proxy)->bool:
        """Performs routine proxy health checkup"""
        try:
            # Get the shared session
            await self._ensure_session
            start_time = time.time()
            # Make an asynchronous request  using 'with'asynchronous context manager
            async with self._session.get(
                url = self.health_check_url,
                allow_redirects=True,
                proxy=proxy._url,
                proxy_auth=aiohttp.BasicAuth(proxy.username, proxy.password) if proxy._auth else None,
                timeout=aiohttp.ClientTimeout(total = self.request_timeout),
            ) as response:
                end_time = time.time()
                response_time = end_time - start_time

                # Check for SUCCESS
                if response.status == 200:
                    proxy.add_response_time(response_time)
                    return True
                else:
                    logger.error(f"{Colors.NOTE}HEALTH_CHECKUP: Proxy {proxy._url} could not be revived ... HTTP_STATUS_CODE({response.status}){Colors.DEFAULT}")
                    return False
                
        except Exception as e:
            logger.error(f"{Colors.NOTE}HEALTH_CHECKUP: Proxy {proxy._url} could not be revived ...  EXCEPTION({e}){Colors.DEFAULT}")
            return False
        

    async def make_request(
        self,
        url: str,
        http_method: str = "GET",
        data: Optional[Any] = None,
        json_data: Optional[Dict[str, Any]] = None,
        max_retries: Optional[int] = None,
        need_optimal: bool = False
    )->Tuple[Optional[str], Optional[str], Optional[str]]:
        """Makes an intelligent HTTP request.\n```return (success, response, exception)"""
        
        # Set max retries if needed
        if not max_retries:
            max_retries = self.max_retries
        # Ensure the avialability of session
        await self._ensure_session
        last_error = None # Holds last error
        used_proxies = set() # Stores the URL of used proxies
        for attempt in range(max_retries):
            # Fetch proxy from proxy pool
            proxy = await self.fetch_proxy(need_optimal)

            # If not fetched
            if not proxy:
                # Exponential backoff -> Good for managing scarce resources, Here - Proxies
                await asyncio.sleep(min(2**attempt, 10)) # max_endurance = 10s
                continue # retry

            # We don't want to use the same proxy again and again => retry !!
            if proxy._url in used_proxies and attempt < max_retries - 1:
                continue
            
            # Mark the proxy as used => add to used_proxies set
            used_proxies.add(proxy._url)
            
            try:
                # Compute the start time
                start_time = time.time()
                # Make an asynchronous request
                async with self._session.request(
                    method = http_method,
                    url = url,
                    json = json_data,
                    data = data,
                    headers = self._get_random_header(self.___headers),
                    proxy = proxy._url
                ) as response:
                    response.raise_for_status()
                    response_time = time.time() - start_time
                    response_data = await response.text()

                    # Check for the response status
                    if response.status < 400:
                        # Mark it as failed
                        async with self._lock:
                            if "captcha" in response_data:
                                logger.warning(f"{Colors.ERROR}***** RESULT: CAPTCHA encountered, retrying ... *****{Colors.DEFAULT}")
                                await asyncio.sleep(60)
                            proxy.record_success(response_time=response_time)
                            # Reflect in the stats
                            self.__proxy_stats['successfull_requests'] += 1
                            self.__proxy_stats['total_requests'] += 1
                            logger.info(f"{Colors.SUCCESS}***** RESULT: Proxy {proxy._url} worked successfully ! *****{Colors.DEFAULT}")
                            return (True, response_data, None)
                            # return {
                            #     "success": True,
                            #     "status": response.status,
                            #     "data": response_data
                            # }
                    else:
                        # Mark proxy as failed
                        async with self._lock:
                            last_error = f"HTTP_STATUS_{response.status}"
                            await self.apply_proxy_penalty(proxy, error = last_error)
                            # Reflect in stats
                            self.__proxy_stats["failed_requests"] += 1
                            self.__proxy_stats['total_requests'] += 1
                            # logger.error(f"{Colors.ERROR}***** RESULT: Proxy {proxy._url} Failed ! => Status Code: {error} *****{Colors.DEFAULT}")

                            # Ensure for ClientError => No retry !!
                            if 400 <= response.status <= 500:
                                try:
                                    payload = response.text()
                                except Exception as inner_e:
                                    payload = inner_e
                                return (False, None, f"ClientError(f{last_error})")
                                # return {
                                #     "success": False,
                                #     "status": response.status,
                                #     "payload": payload,
                                #     "error": f"ClientError --> {last_error}"
                                # }
            
            except aiohttp.ClientProxyConnectionError:
                async with self._lock:
                    await self.apply_proxy_penalty(proxy, "PROXY_CONNECTION_ERROR")
                    # Reflect in stats
                    self.__proxy_stats["failed_requests"] += 1
                    self.__proxy_stats['total_requests'] += 1
                    # logger.error(f"{Colors.ERROR}***** RESULT: Proxy {proxy._url} Failed ! => Client Proxy Connection Error *****{Colors.DEFAULT}")
                last_error = "PROXY_CONNECTION_ERROR"
            except aiohttp.ClientError:
                async with self._lock:
                    await self.apply_proxy_penalty(proxy, "CLIENT_ERROR")
                    # Reflect in stats
                    self.__proxy_stats["failed_requests"] += 1
                    self.__proxy_stats['total_requests'] += 1
                    # logger.error(f"{Colors.ERROR}***** RESULT: Proxy {proxy._url} Failed ! => Client Error *****{Colors.DEFAULT}")
                last_error = "CLIENT_ERROR"
            except asyncio.TimeoutError:
                async with self._lock:
                    await self.apply_proxy_penalty(proxy, "TIMEOUT_ERROR")
                    # Reflect in stats
                    self.__proxy_stats["failed_requests"] += 1
                    self.__proxy_stats['total_requests'] += 1
                    # logger.error(f"{Colors.ERROR}***** RESULT: Proxy {proxy._url} Failed ! => Asyncio Timeout Error *****{Colors.DEFAULT}")
                last_error = "TIMEOUT_ERROR"
            except Exception as e:
                async with self._lock:
                    await self.apply_proxy_penalty(proxy, f"UNKNOWN_ERROR({str(e)})")
                    # Reflect in stats
                    self.__proxy_stats["failed_requests"] += 1
                    self.__proxy_stats['total_requests'] += 1
                    # logger.error(f"{Colors.ERROR}***** RESULT: Proxy {proxy._url} Failed ! => Unknown Error ({e}) *****{Colors.DEFAULT}")
                last_error = f"UNKNOWN_ERROR({str(e)})"

            if attempt < max_retries - 1:
                # Exponential backoff
                await asyncio.sleep(min(2**attempt, 10))



        logger.error(f"{Colors.ERROR}***** RESULT: Proxy {proxy._url} Failed ! => {last_error} *****{Colors.DEFAULT}")

        return (False, None, last_error)
        # return {
        #     "success": False,
        #     "critical_error": last_error
        # }
        
    # Statistics Related Operations
    @property
    def get_statistics(self)->Dict[str, Any]:
        """Get overall performance statistics"""
        # Get the available proxies (First update based on current time frame)
        for proxy in self.proxies:
            proxy._is_available # Get the updated status based on the current time

        # Generate statistics
        proxy_stats = {
            
            "total_proxies": len(self.proxies),
            "ACTIVE": len([proxy for proxy in self.proxies if proxy.status == ProxyStatus.ACTIVE]),
            "BANNED": len([proxy for proxy in self.proxies if proxy.status == ProxyStatus.BANNED]),
            "COOLDOWN": len([proxy for proxy in self.proxies if proxy.status == ProxyStatus.COOLDOWN]),
            "REVIVING": len([proxy for proxy in self.proxies if proxy.status == ProxyStatus.REVIVING]), 
            # Unpack the proxy manager stats
            **self.__proxy_stats
        }

        # Get the mass success and failure rate
        if proxy_stats["total_requests"] > 0: # There must be some recorded requests
            proxy_stats["success_rate"] =  (proxy_stats["successfull_requests"]/proxy_stats["total_requests"]) * 100
            proxy_stats["failure_rate"] = (proxy_stats["failed_requests"]/proxy_stats["total_requests"]) * 100
        else: 
            proxy_stats["success_rate"] = 0.0
            proxy_stats["failure_rate"] = 0.0
        
        # Get top 5 performers
        top_performing_proxies = sorted([proxy for proxy in self.proxies if proxy.success_counts > 0], key = lambda proxy: (proxy._get_success_rate, -proxy.get_average_response_time), reverse = True)[:5]
        # Get the top performing proxies
        proxy_stats["top_performing_proxies"] = [
            {
                "proxy": proxy._url,
                "status": proxy.status,
                "average_response_time": proxy.get_average_response_time,
               
               
                "success_count": proxy.success_counts,
                "failure_count": proxy.failure_counts,
                "success_rate": proxy._get_success_rate,
            }
            for proxy in top_performing_proxies
        ]

        return proxy_stats
    
    @property
    def _log_statistics(self):
        """Logs proxy statistics"""
        stats = self.get_statistics
        log_stats = "" # string representation of stats
        for i,j in stats.items():
            log_stats += f"{i} = {j}\n"
        logger.info(
            f"{Colors.NOTE}\n##### Proxy Statistics #####\n{log_stats}{Colors.DEFAULT}"
        )
    


    async def _shutdown_manager(self):
        """Shuts down the proxy manager"""
        logger.info(f"{Colors.EXCLUSIVE}Shutting down the ProxyManager ...{Colors.DEFAULT}")
        self.shutdown.set() # set the internal flag to True
        
        # Cancel background tasks
        if self.bg_tasks:
            for task in self.bg_tasks:
                if not task.done():
                    task.cancel()
        
        # We should wait for the tasks to complete
        await asyncio.gather(*self.bg_tasks, return_exceptions=True)
        self.bg_tasks.clear()
        # Close th shared connection pool
        if self._session and not self._session.closed:
            await self._session.close()
            self._session = None
        logger.info(f"{Colors.EXCLUSIVE}ProxyManager shut down successfull !{Colors.DEFAULT}")

    
    # Operator Overloading
    async def __aenter__(self):
        """Overloaded async context manager"""
        await self._ensure_session
        await self._run_background_tasks()
        return self
    
    async def __aexit__(self, exc_type, exc_value, exc_tb):
        """Overloaded async context manager exit"""
        await self._shutdown_manager()

    @property
    def performance_report(self):
        """Returns the plot generated by proxy manager"""
        # Get the proxy stats
        stats = self.get_statistics
        x = [key for key in list(stats.keys())[:12]]
        y = [value for value in list(stats.values())[:12]]
        # BAR CHART MODEL
        set_matplotlib_formats('svg') # Get in SVG format -> Ensures scalability
        fig, ax = plt.subplots()
        # ax.autoscale_view(tight=True)
        bars = ax.bar(x, y)
        ax.bar_label(container=bars, fmt="%.2f", padding=5, color = 'blue', fontsize = 10)
        ax.set_title("Performance Report")
        ax.set_xlabel("Parameters")
        ax.set_ylabel("Values")
        plt.xticks(rotation = 45, ha = "right")
        plt.tight_layout()
        plt.margins(0.1)
        # timestamp = datetime.now().strftime("%d_%m_%Y_%I_%M_%S")
        # plt.savefig(f"proxy_report_{timestamp}.svg")
        plt.savefig(f"proxy_report.svg")


async def main():
    # Get all available proxies from source
    proxies = []
    with open("app/ProxyManager/source.txt") as fh:
        lines = fh.readlines()
        for line in lines:
            if line.strip():
                record = line.split()[:2]
                host, port = record[0].split(":")
                protocol = record[-1] if record[-1] else "http"
                proxies.append({"host": host, "port": int(port), "protocol": protocol.lower()})
    
    # Async Context Manager
    async with ProxyManager(
        proxy_pool=proxies,
        cooldown_duration=60,
        ban_duration=300,
        revival_check_interval=120,
        max_retries=10
    ) as pm:
        tasks = []
        target_url = "https://www.google.com" # Bypassing Google is the main challange => The proxy which bypasses successfully is of our interest
        for _ in range(10):
            task = asyncio.create_task(pm.make_request(target_url))
            tasks.append(task)
        # If want to check the overall running
        result = await asyncio.gather(*tasks, return_exceptions=True)
        print(result)
        pm.performance_report
        
        # If want to get the first proxy which succeeds
'''     
        done_queue, pending_queue = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
        result = None
        for job in done_queue:
            result = job.result()
            if result:
                return result
        
        for job in pending_queue:
            job.cancel()
            with suppress(asyncio.CancelledError):
                await job
        return None
'''
    
if __name__ == '__main__':
    asyncio.run(main())

