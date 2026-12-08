"""Connection to one DSS server, as a provider."""
import logging
import os
import time
from typing import Dict, List, Optional, Tuple

import httpx

# DSSClient stores session ids in the system keyring, which does not exist on
# headless cluster nodes; we keep them in session files instead (see session.py).
os.environ.setdefault('PYTHON_KEYRING_BACKEND', 'keyring.backends.null.Keyring')

from itksnap_dss import DSSClient  # noqa: E402

from .config import Server, Service  # noqa: E402
from .session import (LoginError, read_session, session_valid, token_login,  # noqa: E402
                      use_session, write_session)

log = logging.getLogger(__name__)

FINAL_TICKET_STATES = ('success', 'failed', 'timeout', 'deleted')


def service_entry(githash: str, stage: Optional[str] = None) -> str:
    """An entry of the 'services' list sent to the DSS server: the githash, or
    'githash:stage' to match only tickets in that stage."""
    return githash if stage is None else '%s:%s' % (githash, stage)


class DSSConnection:

    def __init__(self, server: Server, client_factory=DSSClient):
        self.server = server
        self.client = client_factory(server.url)
        self.logged_in = False
        self._services_cache = None
        self._services_time = 0.0
        self._stages_cache: Dict[str, List[str]] = {}
        self._warned = set()

    def login(self):
        """Use the saved session; if there is none (or it is no longer valid),
        create one from the server's one-time token_file, if configured."""
        srv = self.server
        sid = read_session(srv.session_file)
        if sid:
            use_session(self.client, sid)
            if session_valid(self.client):
                self.logged_in = True
                return
            log.warning('%s: saved session in %s is no longer valid', srv.key, srv.session_file)
        if srv.token_file and os.path.exists(srv.token_file):
            with open(srv.token_file) as f:
                token = f.read().strip()
            if token and token != getattr(self, '_used_token', None):
                self._used_token = token
                try:
                    sid = token_login(self.client, token)
                except Exception as e:
                    raise LoginError('%s: login with token from %s failed (tokens work only '
                                     'once): %s' % (srv.key, srv.token_file, e))
                write_session(srv.session_file, sid)
                log.info('%s: logged in with token from %s; session saved to %s',
                         srv.key, srv.token_file, srv.session_file)
                self.logged_in = True
                return
        raise LoginError('%s: no valid DSS session; run `dss-cluster-sched login <config> %s`'
                         % (srv.key, srv.key))

    def _call(self, fn, *args, **kwargs):
        """Call a client method, logging in first if needed and again if the
        session has expired."""
        if not self.logged_in:
            self.login()
        try:
            return fn(*args, **kwargs)
        except httpx.HTTPStatusError as e:
            if e.response.status_code in (401, 403):
                log.info('%s: session rejected, logging in again', self.server.key)
                self.login()
                return fn(*args, **kwargs)
            raise

    # -- services -----------------------------------------------------------

    def provider_services(self, max_age: float) -> List[Dict]:
        """Current services this provider serves on the server: dicts with
        service, version, hash. Cached for max_age seconds."""
        if self._services_cache is None or time.time() - self._services_time > max_age:
            df = self._call(self.client.dssp_list_services)
            rows = [] if df is None else df.to_dict('records')
            self._services_cache = [r for r in rows if str(r['provider']) == self.server.provider]
            self._services_time = time.time()
        return self._services_cache

    def service_stages(self, githash: str) -> List[str]:
        """Stage names declared in the service.json of a service (empty for a
        single-stage service). A githash never changes, so this is cached for good."""
        if githash not in self._stages_cache:
            r = self._call(self.client.get_, 'api/services/%s/detail' % githash)
            self._stages_cache[githash] = [s.get('name') for s in (r.json().get('stages') or [])]
        return self._stages_cache[githash]

    def resolve(self, services: List[Service], max_age: float) -> Dict[str, str]:
        """Map service entries to service keys, for the configured services
        available on this server. An entry is a githash, or 'githash:stage' for a
        service limited to one stage; it is what the DSS server expects in the
        'services' list. A service given by name matches all its current versions."""
        out = {}
        avail = self.provider_services(max_age)
        for svc in services:
            for row in avail:
                if (svc.githash and row['hash'] == svc.githash) or \
                   (svc.name and row['service'] == svc.name):
                    if svc.stage is not None and svc.stage not in self.service_stages(row['hash']):
                        msg = ('%s: service %s (%s) has no stage %r; ignoring it for %s'
                               % (self.server.key, row['service'], row['hash'], svc.stage, svc.key))
                        if msg not in self._warned:
                            self._warned.add(msg)
                            log.warning(msg)
                        continue
                    e = service_entry(row['hash'], svc.stage)
                    if e in out and out[e] != svc.key:
                        log.warning('%s: service %s (%s) matched by both %s and %s; using %s',
                                    self.server.key, row['service'], e, out[e], svc.key, out[e])
                        continue
                    out[e] = svc.key
        return out

    def available(self, entries: List[str]) -> List[Dict]:
        """Ready tickets among the service entries (see resolve), one row per
        service and stage, in claim priority order. Each row has service (githash),
        service_name, ready_tickets and stage (None for single-stage services)."""
        if not entries:
            return []
        df = self._call(self.client.dssp_available_services, entries)
        return [] if df is None else df.to_dict('records')

    # -- tickets ------------------------------------------------------------

    def claim(self, entries: List[str], provider_code: str,
              timeout: int) -> Optional[Tuple[int, str, Optional[str]]]:
        """Temporarily claim the next ready ticket for these service entries (see
        resolve). Returns (ticket id, service githash, stage of the ticket), or
        None. The stage is None for a single-stage service."""
        df = self._call(self.client.dssp_claim_ticket, entries, self.server.provider,
                        provider_code, claim_timeout=timeout)
        if df is None or len(df) == 0:
            return None
        return int(df['ticket'].iloc[0]), str(df['service'].iloc[0]), df['stage'].iloc[0]

    def renew(self, ticket: int, provider_code: str, timeout: Optional[int] = None) -> bool:
        return self._call(self.client.dssp_renew_claim, ticket, self.server.provider,
                          provider_code, claim_timeout=timeout)

    def ticket_status(self, ticket: int) -> str:
        r = self._call(self.client.get_, 'api/pro/tickets/%d/status' % ticket)
        return r.text.strip()

    def log(self, ticket: int, category: str, message: str):
        """Post to the ticket log; failures are logged but not raised."""
        try:
            self._call(self.client.dssp_log, ticket, category, message)
        except Exception as e:
            log.warning('%s: could not post to log of ticket %d: %s', self.server.key, ticket, e)
