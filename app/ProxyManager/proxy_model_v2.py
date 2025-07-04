import logging
from enum import Enum
from dataclasses import dataclass, field
from typing import Optional, Dict, Tuple, List, NoReturn
from collections import deque
import time

import sys
import os
"""To import extrenal sibling module"""
curr_dir = os.path.dirname(os.path.abspath(__file__))
parent_dir = os.path.dirname(curr_dir)
# Add to system path
sys.path.append(parent_dir)
import settings

# Instantiate logger 
logging.basicConfig(format = "%(asctime)s - %(module)s - %(function)s - %(lineno)d - %(message)s", datefmt = "%d/%m/%Y %I:%M:%S", handlers=[logging.StreamHandler(), logging.FileHandler(filename = settings.settings.log_file, mode='w', encoding='utf-8')])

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
    # Authentication
    _auth: bool = False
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
    
    # Essential Operator Overloading
    def __lt__(self, other):
        """For heap (priority) operations, prefer faster proxies **(strict)**"""
        return self.get_average_response_time < other.get_average_response_time
    
    def __repr__(self):
        return f"{self._url}, {self.status}"


if __name__ == '__main__':
    p = Proxy('usg',1829)
    print(p)