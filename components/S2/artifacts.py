"""Read only explicitly authorized artifact registries. No redirects or proxies."""
import hashlib
import json
from pathlib import Path
from urllib.parse import urlsplit, unquote
from urllib.request import build_opener, ProxyHandler, HTTPRedirectHandler, Request
from .contracts import require, Invalid

class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):
        raise Invalid('Registry redirect rejected')

class Registry:
    def __init__(self, prefixes=(), directory=None, timeout=3, limit=1048576):
        self.prefixes=tuple(prefixes); self.directory=Path(directory).resolve() if directory else None
        self.timeout=timeout; self.limit=limit
        self.opener=build_opener(ProxyHandler({}),NoRedirect())
        for prefix in self.prefixes:
            p=urlsplit(prefix)
            require(p.scheme in ('http','https') and p.hostname and not p.username and not p.password and not p.query and not p.fragment and prefix.endswith('/'),'Registry prefixes must be absolute HTTP(S) directory URLs ending in /')
    def load(self,d):
        uri=d['uri']; p=urlsplit(uri)
        require(not p.username and not p.password and not p.query and not p.fragment,'Invalid registry URI')
        path=unquote(p.path)
        require(not any(x in ('.','..') for x in path.split('/')) and '\\' not in path and '%' not in path,'Unsafe registry path')
        if p.scheme=='registry':
            require(self.directory is not None,'No local registry directory configured')
            require(p.netloc and p.netloc not in ('.','..') and '/' not in p.netloc and '\\' not in p.netloc,'Invalid registry namespace')
            f=(self.directory/p.netloc/path.lstrip('/')).resolve()
            require(f.is_relative_to(self.directory),'Registry path outside configured directory')
            with f.open('rb') as fd: raw=fd.read(self.limit+1)
        else:
            require(p.scheme in ('http','https') and any(uri.startswith(x) for x in self.prefixes),'Registry URI not authorized; configure S2_REGISTRY_URLS')
            with self.opener.open(Request(uri,headers={'Accept':'application/json'}),timeout=self.timeout) as fd: raw=fd.read(self.limit+1)
        require(len(raw)<=self.limit,'Artifact exceeds size limit')
        require(hashlib.sha256(raw).hexdigest()==d['hash_sha256'].lower(),'Artifact SHA-256 mismatch')
        obj=json.loads(raw); require(isinstance(obj,dict),'Artifact must be JSON object')
        return obj
