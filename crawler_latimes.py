import argparse
import csv
import os
import queue
import re
import threading
import time
from collections import defaultdict
from dataclasses import dataclass
from urllib.parse import urljoin, urlparse, urldefrag

import requests
from bs4 import BeautifulSoup
from urllib import robotparser


ALLOWED_CT_PREFIXES = (
    "text/html",
    "application/pdf",
    "application/msword",
    "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
    "image/",
)

ALLOWED_EXT_RE = re.compile(
    r".*\.(?:html?|pdf|docx?|jpg|jpeg|png|gif|webp|svg)(?:\?.*)?$",
    re.IGNORECASE
)

SESSION = requests.Session()
SESSION.headers.update({
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
    "Accept-Language": "en-US,en;q=0.9",
    "Accept-Encoding": "gzip, deflate, br"
})


@dataclass
class Task:
    url: str
    depth: int


class CsvWriter:
    def __init__(self, path, header):
        self.path = path
        self.lock = threading.Lock()
        self.file = open(path, "w", newline="", encoding="utf-8")
        self.writer = csv.writer(self.file)
        self.writer.writerow(header)
        self.file.flush()

    def write(self, row):
        with self.lock:
            self.writer.writerow(row)
            self.file.flush()

    def close(self):
        with self.lock:
            try:
                self.file.close()
            except:
                pass


class Politeness:
    def __init__(self, delay_seconds: float):
        self.delay = max(0.0, float(delay_seconds))
        self.lock = threading.Lock()
        self.last_time = 0.0

    def wait(self):
        if self.delay <= 0:
            return
        with self.lock:
            now = time.time()
            delta = now - self.last_time
            if delta < self.delay:
                time.sleep(self.delay - delta)
            self.last_time = time.time()



def canonicalize_url(url: str) -> str:
    url = url.strip()
    url, _frag = urldefrag(url)
    parsed = urlparse(url)
    scheme = parsed.scheme.lower() if parsed.scheme else "https"
    netloc = parsed.netloc.lower()
    path = parsed.path or "/"
    query = ("?" + parsed.query) if parsed.query else ""
    return f"{scheme}://{netloc}{path}{query}"

def in_domain(url: str, domain: str) -> bool:
    try:
        host = urlparse(url).netloc.lower()
        domain = domain.lower().lstrip(".")
        return host == domain or host.endswith("." + domain)
    except Exception:
        return False

def should_enqueue(url: str, domain: str, max_depth: int, depth: int) -> bool:
    if depth > max_depth:
        return False
    if not in_domain(url, domain):
        return False
    path = urlparse(url).path
    if path == "" or path.endswith("/"):
        return True  # might be html
    if ALLOWED_EXT_RE.match(path):
        return True
    if "." not in os.path.basename(path):
        return True
    return False

def extract_links(base_url: str, html_bytes: bytes) -> list:
    try:
        from bs4.element import SoupStrainer
        only_a = SoupStrainer("a")
        soup = BeautifulSoup(html_bytes, "html.parser", parse_only=only_a)
        links = []
        for a in soup.find_all("a", href=True):
            href = a["href"]
            abs_url = canonicalize_url(urljoin(base_url, href))
            links.append(abs_url)
        return links
    except Exception:
        return []

def is_allowed_content_type(ct: str) -> bool:
    if not ct:
        return False
    ct = ct.split(";")[0].strip().lower()
    return any(ct.startswith(prefix) for prefix in ALLOWED_CT_PREFIXES)


class Crawler:
    def __init__(self, seed: str, domain: str, max_pages: int, max_depth: int, threads: int,
                 politeness_delay: float, timeout: int, obey_robots: bool):
        self.seed = canonicalize_url(seed)
        self.domain = domain
        self.max_pages = max_pages
        self.max_depth = max_depth
        self.threads = max(1, threads)
        self.politeness = Politeness(politeness_delay)
        self.timeout = timeout
        self.obey_robots = obey_robots

        # Frontier and bookkeeping
        self.frontier = queue.Queue()
        self.frontier.put(Task(self.seed, 0))

        self.visited = set()
        self.visited_lock = threading.Lock()

        self.total_fetched = 0
        self.total_fetched_lock = threading.Lock()

        self.fetch_csv = CsvWriter("fetch_latimes.csv", ["URL", "Status"])
        self.visit_csv = CsvWriter("visit_latimes.csv", ["URL", "Size(Bytes)", "Outlinks", "Content-Type"])
        self.urls_csv = CsvWriter("urls_latimes.csv", ["URL", "Indicator"])

        self.rp = None
        if self.obey_robots:
            self.rp = robotparser.RobotFileParser()
            robots_url = f"https://{domain}/robots.txt" if "://" not in domain else urljoin(domain, "/robots.txt")
            try:
                self.rp.set_url(robots_url)
                self.rp.read()
            except Exception:
                self.rp = None 

    def can_fetch(self, url: str) -> bool:
        if not self.obey_robots or self.rp is None:
            return True
        try:
            return self.rp.can_fetch("*", url)
        except Exception:
            return True

    def worker(self):
        while True:
            try:
                task = self.frontier.get(timeout=1.0)
            except queue.Empty:
                return

            url, depth = task.url, task.depth

            with self.visited_lock:
                if url in self.visited:
                    self.frontier.task_done()
                    continue
                self.visited.add(url)

            self.politeness.wait()

            status_code = None
            content_type = ""
            content = b""
            outlinks = []
            size_bytes = 0

            if not self.can_fetch(url):
                status_code = 403  
                self.fetch_csv.write([url, status_code])
                self.urls_csv.write([url, "OK"])
                self.frontier.task_done()
                continue

            try:
                resp = SESSION.get(url, timeout=self.timeout, allow_redirects=True)
                status_code = resp.status_code
                self.fetch_csv.write([url, status_code])

                self.urls_csv.write([url, "OK"])

                content_type = resp.headers.get("Content-Type", "")

                if 200 <= status_code < 300:
                    if is_allowed_content_type(content_type):
                        content = resp.content
                        size_bytes = len(content)

                        if content_type.lower().startswith("text/html"):
                            outlinks = extract_links(url, content)
                            for link in outlinks:
                                indicator = "OK" if in_domain(link, self.domain) else "N_OK"
                                self.urls_csv.write([link, indicator])
                                if should_enqueue(link, self.domain, self.max_depth, depth + 1):
                                    self.frontier.put(Task(link, depth + 1))
                        else:
                            outlinks = [] 

                        self.visit_csv.write([url, size_bytes, len(outlinks), content_type.split(";")[0]])
                else:
                    pass

            except requests.RequestException:
                status_code = -1  
                self.fetch_csv.write([url, status_code])
                self.urls_csv.write([url, "OK"])
            finally:
                with self.total_fetched_lock:
                    self.total_fetched += 1
                self.frontier.task_done()

            with self.total_fetched_lock:
                if self.total_fetched >= self.max_pages:
                    while True:
                        try:
                            _ = self.frontier.get_nowait()
                            self.frontier.task_done()
                        except queue.Empty:
                            break
                    return

    def run(self):
        threads = []
        for _ in range(self.threads):
            t = threading.Thread(target=self.worker, daemon=True)
            t.start()
            threads.append(t)
        for t in threads:
            t.join()

        self.fetch_csv.close()
        self.visit_csv.close()
        self.urls_csv.close()

def main():
    parser = argparse.ArgumentParser(description="Polite multithreaded crawler for latimes.com")
    parser.add_argument("--seed", default="https://www.latimes.com", help="Seed URL")
    parser.add_argument("--domain", default="latimes.com", help="Allowed domain (root)")
    parser.add_argument("--max_pages", type=int, default=20000, help="Max pages to fetch (attempted)")
    parser.add_argument("--max_depth", type=int, default=16, help="Max crawl depth (seed=0)")
    parser.add_argument("--threads", type=int, default=7, help="Number of crawling threads")
    parser.add_argument("--politeness", type=float, default=2.0, help="Global politeness delay (seconds)")
    parser.add_argument("--timeout", type=int, default=20, help="Per-request timeout (seconds)")
    parser.add_argument("--no_robots", action="store_true", help="Ignore robots.txt")
    args = parser.parse_args()

    crawler = Crawler(
        seed=args.seed,
        domain=args.domain,
        max_pages=args.max_pages,
        max_depth=args.max_depth,
        threads=args.threads,
        politeness_delay=args.politeness,
        timeout=args.timeout,
        obey_robots=(not args.no_robots),
    )
    crawler.run()
    print("Crawl finished. Generated: fetch_latimes.csv, visit_latimes.csv, urls_latimes.csv")

if __name__ == "__main__":
    main()
