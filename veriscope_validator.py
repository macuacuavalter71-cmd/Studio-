# -*- coding: utf-8 -*-
"""
VERISCOPE VALIDATOR - APENAS VALIDAÇÃO DE USER UNKNOWNS
ARQUITETURA HEADLESS (COLAB CLI + GITHUB ACTIONS)
OBJETIVO: Identificar emails inválidos nos 66 provedores e salvar em user_unknowns_acumulado.csv
SEM ENVIO REAL (SEM DATA), SEM DNS/DESEC.
"""
import os, sys, ssl, time, socket, json, tempfile, base64, ipaddress, threading, resource, re, gc, csv, hashlib
import concurrent.futures, traceback, glob, shutil, random
from datetime import datetime, timezone, timedelta
from collections import defaultdict, deque
from itertools import islice
import requests, dns.resolver, psutil, pyarrow.parquet as pq
from huggingface_hub import HfApi, hf_hub_download, snapshot_download

try:
    import paramiko
except ImportError:
    paramiko = None

# --- CONFIGURAÇÃO E CONSTANTES ---
HF_TOKEN = os.environ.get("HF_TOKEN", "").strip()
os.environ["HF_HUB_DISABLE_PROGRESS_BARS"] = "1"
os.environ["TQDM_DISABLE"] = "1"
os.environ["PYTHONUNBUFFERED"] = "1"

HF_LOGS_REPO = "Valter3B/Campaign_Logs"
HF_TRADER_REPO = "Valter3B/Trader_Emails"
HF_ARACLOUD_REPO = "Valter3B/aracloud-servers"

BASE_LOCAL = "/content/campaign_validator"
DIR_EMAILS = "/content/emails_db"
LOG_DIR = os.path.join(BASE_LOCAL, "logs")
UNKNOWN_FILE_LOCAL = os.path.join(BASE_LOCAL, "user_unknowns_acumulado.csv")
SAIDA_UNKNOWN = "/content/user_unknowns_final.csv"

SMTP_TIMEOUT = 15
SMTP_TIMEOUT_ASIATICO = 30
SMTP_RECV_TIMEOUT = 20
ARACLOUD_AUTH_URL = "https://vhi.servermania.com:5000/v3"
SSH_CONNECT_TIMEOUT = 15

# Limites de RCPT por provedor (Crucial para não ser bloqueado)
RCPT_LIMITS = {
    "telkomsa.net": 1715, "rock.com": 2126, "walla.com": 1908, "sprintpcs.com": 1000,
    "pisem.net": 1000, "oranga.fr": 1000, "bebo.com": 100, "cemsmail.org": 100,
    "dreamwiz.com": 100, "google.com": 100, "googlemail.com": 100, "youtube.com": 100,
    "bk.ru": 100, "inbox.ru": 100, "list.ru": 100, "mail.ru": 100, "ukr.net": 100,
    "yahoo.co.jp": 100, "nate.com": 77, "yeah.net": 79, "telus.net": 75,
    "student.gccisd.net": 47, "amorki.pl": 67, "poczta.onet.pl": 48, "onet.eu": 48,
    "onet.pl": 48, "op.pl": 48, "freemail.hu": 45, "myemailboxmail.com": 50,
    "trbvm.com": 50, "ya.ru": 36, "qq.com": 33, "vip.qq.com": 30, "foxmail.com": 30,
    "naver.com": 29, "eyou.com": 30, "email.cz": 32, "hot.com": 22, "breakthru.com": 20,
    "clear.net.nz": 20, "pchome.com.tw": 20, "yandex.com": 16, "poczta.pl": 13,
    "terra.com.br": 13, "yandex.ru": 11, "dodgeit.com": 10, "seznam.cz": 2,
    "gmail.com": 2, "interia.eu": 2, "interia.pl": 2, "poczta.fm": 8, "21cn.com": 3,
    "docomo.ne.jp": 3, "gaggle.net": 1,
}
RCPT_DEFAULT = 50

PROVEDORES_66_TESTADOS = {
    "telkomsa.net", "rock.com", "walla.com", "sprintpcs.com", "pisem.net", "oranga.fr",
    "bebo.com", "cemsmail.org", "dreamwiz.com", "google.com", "googlemail.com", "youtube.com",
    "bk.ru", "inbox.ru", "list.ru", "mail.ru", "ukr.net", "yahoo.co.jp", "nate.com", "yeah.net",
    "telus.net", "student.gccisd.net", "amorki.pl", "poczta.onet.pl", "onet.eu", "onet.pl",
    "op.pl", "freemail.hu", "myemailboxmail.com", "trbvm.com", "ya.ru", "qq.com", "vip.qq.com",
    "foxmail.com", "naver.com", "eyou.com", "email.cz", "hot.com", "breakthru.com",
    "clear.net.nz", "pchome.com.tw", "yandex.com", "poczta.pl", "terra.com.br", "yandex.ru",
    "dodgeit.com", "seznam.cz", "gmail.com", "interia.eu", "interia.pl", "poczta.fm",
    "libero.it", "virgilio.it", "live.co.uk", "yandex.net", "vipmail.net", "clearwire.net",
    "i.ua", "rambler.ru", "love.com", "univision.com", "qip.ru", "21cn.com", "docomo.ne.jp", "gaggle.net",
}

PROVEDORES_ASIATICOS = {
    "naver.com", "nate.com", "dreamwiz.com", "qq.com", "foxmail.com", "vip.qq.com",
    "yeah.net", "21cn.com", "eyou.com", "docomo.ne.jp", "yahoo.co.jp", "pchome.com.tw",
}

# --- VARIÁVEIS GLOBAIS ---
GLOBAL = {}
LOG_FILE = None
DEBUG_LOG = None

def reset_global_state():
    global GLOBAL
    GLOBAL.clear()
    GLOBAL.update({
        "exec_id": "val_" + str(int(time.time())),
        "monitor_running": True, "start_time": time.time(), "emergency_stop": False,
        "user_unknowns": set(), "user_unknowns_lock": threading.Lock(),
        "aracloud_contas": {}, "aracloud_lock": threading.Lock(),
        "aracloud_ips_ativos": [], "aracloud_ips_usados_hoje": set(),
        "aracloud_clients_ssh": {}, "workers": [], "workers_lock": threading.Lock(),
        "workers_ativos": 0, "emails_read": 0, "pq_total": 0, "pq_downloaded": 0,
        "unknowns_found": 0, "unknowns_lock": threading.Lock(),
        "vps_quarantine": {}, "vps_quarantine_lock": threading.Lock(),
    })
    return GLOBAL["exec_id"]

def dizer(msg, save=True):
    ts = datetime.now().strftime("%H:%M:%S")
    line = f"[{ts}] {msg}"
    print(line, flush=True)
    if save and LOG_FILE:
        try:
            with open(LOG_FILE, "a", encoding="utf-8") as f: f.write(line + "\n")
        except: pass

def debug_log(msg):
    if not DEBUG_LOG: return
    ts = datetime.now().strftime("%H:%M:%S.%f")[:-3]
    try:
        with open(DEBUG_LOG, "a", encoding="utf-8") as f: f.write(f"[{ts}] {msg}\n")
    except: pass

def salvar_unknown(email, provedor):
    try: email = email.lower().strip()
    except: return
    if not email or "@" not in email: return
    
    with GLOBAL["user_unknowns_lock"]:
        if email in GLOBAL["user_unknowns"]: return
        GLOBAL["user_unknowns"].add(email)
        
    with GLOBAL["unknowns_lock"]:
        GLOBAL["unknowns_found"] += 1
        
    try:
        os.makedirs(os.path.dirname(UNKNOWN_FILE_LOCAL) or ".", exist_ok=True)
        file_exists = os.path.exists(UNKNOWN_FILE_LOCAL) and os.path.getsize(UNKNOWN_FILE_LOCAL) > 0
        with open(UNKNOWN_FILE_LOCAL, "a", encoding="utf-8", newline="") as f:
            writer = csv.writer(f)
            if not file_exists:
                writer.writerow(["email", "provedor", "primeiro_visto", "vezes_rejeitado"])
            writer.writerow([email, provedor, datetime.now().isoformat(), 1])
    except Exception as e:
        debug_log(f"salvar_unknown: {e}")

# --- REDE E SMTP ---
def resolver_hostname_para_ip(hostname):
    if not hostname: return None
    try:
        ipaddress.ip_address(hostname)
        return hostname
    except ValueError: pass
    try: return socket.gethostbyname(hostname)
    except: 
        try:
            answers = dns.resolver.resolve(hostname, 'A')
            if answers: return str(answers[0])
        except: pass
    return None

def recv_smtp(sock, timeout=None):
    if timeout is None: timeout = SMTP_RECV_TIMEOUT
    deadline = time.time() + timeout
    buf = b""
    lines = []
    while True:
        restante = deadline - time.time()
        if restante <= 0: break
        try:
            sock.settimeout(max(0.5, restante))
            data = sock.recv(131072)
        except: break
        if not data: break
        buf += data
        while b"\r\n" in buf:
            ln, buf = buf.split(b"\r\n", 1)
            lines.append(ln.decode(errors="ignore"))
        if lines:
            m = re.match(r"^(\d{3})([- ]?)(.*)$", lines[-1])
            if m and m.group(2) != "-": break
    resp, cur = [], []
    for s in lines:
        cur.append(s)
        m = re.match(r"^(\d{3})([- ]?)(.*)$", s)
        if m and m.group(2) != "-":
            resp.append(" ".join(cur))
            cur = []
    if cur: resp.append(" ".join(cur))
    return resp

def criar_contexto_tls():
    ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    ctx.check_hostname = False
    ctx.verify_mode = ssl.CERT_NONE
    try: ctx.set_ciphers("DEFAULT:@SECLEVEL=1")
    except: pass
    return ctx

def get_timeout(provedor):
    return SMTP_TIMEOUT_ASIATICO if provedor in PROVEDORES_ASIATICOS else SMTP_TIMEOUT

def handshake_smtp(sock, conta, mx_host, worker_id, worker_ip, provedor):
    ehlo = conta.get("base", "veriscope") + "." + conta.get("domain", "local")
    try:
        sock.sendall(f"EHLO {ehlo}\r\n".encode())
        ehlo_resp = recv_smtp(sock)
        if not ehlo_resp or not ehlo_resp[0].startswith("250"):
            return sock, False
        
        if "STARTTLS" in "\n".join(ehlo_resp).upper():
            sock.sendall(b"STARTTLS\r\n")
            tls_resp = recv_smtp(sock)
            if tls_resp and tls_resp[0].startswith("220"):
                try:
                    is_channel = isinstance(sock, paramiko.Channel) if paramiko else False
                    if is_channel:
                        # Wrapper para TLS sobre canal SSH
                        class SSLChannelWrapper:
                            def __init__(self, channel, server_hostname):
                                self._channel = channel
                                ctx = criar_contexto_tls()
                                self._incoming = ssl.MemoryBIO()
                                self._outgoing = ssl.MemoryBIO()
                                self._sslobj = ctx.wrap_bio(self._incoming, self._outgoing, server_hostname=server_hostname)
                                self._fazer_handshake()
                            def _escoar_saida(self):
                                while True:
                                    data = self._outgoing.read()
                                    if not data: break
                                    try: self._channel.sendall(data)
                                    except: return
                            def _alimentar_entrada(self, timeout):
                                self._channel.settimeout(timeout)
                                try:
                                    data = self._channel.recv(65536)
                                    if not data: self._incoming.write_eof(); return False
                                    self._incoming.write(data); return True
                                except socket.timeout: raise
                            def _fazer_handshake(self):
                                while True:
                                    try:
                                        self._sslobj.do_handshake(); self._escoar_saida(); return
                                    except ssl.SSLWantReadError:
                                        self._escoar_saida(); self._alimentar_entrada(10)
                                    except ssl.SSLWantWriteError: self._escoar_saida()
                            def sendall(self, data):
                                view = memoryview(data) if not isinstance(data, memoryview) else data
                                total = len(view); enviado = 0
                                while enviado < total:
                                    try:
                                        written = self._sslobj.write(view[enviado:]); enviado += written; self._escoar_saida()
                                    except ssl.SSLWantWriteError: self._escoar_saida()
                            def recv(self, n=65536):
                                while True:
                                    try:
                                        out = self._sslobj.read(n); self._escoar_saida(); return out
                                    except ssl.SSLWantReadError:
                                        self._escoar_saida()
                                        if not self._alimentar_entrada(self._channel.gettimeout() or 10): return b""
                                    except ssl.SSLWantWriteError: self._escoar_saida()
                            def settimeout(self, t): self._channel.settimeout(t)
                            def gettimeout(self): return self._channel.gettimeout()
                            def close(self):
                                try: self._sslobj.unwrap()
                                except: pass
                                try: self._channel.close()
                                except: pass
                        sock = SSLChannelWrapper(sock, server_hostname=mx_host)
                    else:
                        ctx = criar_contexto_tls()
                        sock = ctx.wrap_socket(sock, server_hostname=mx_host)
                    
                    sock.sendall(f"EHLO {ehlo}\r\n".encode())
                    ehlo2_resp = recv_smtp(sock)
                    if not ehlo2_resp or not ehlo2_resp[0].startswith("250"):
                        return sock, False
                except Exception as e:
                    debug_log(f"TLS handshake falhou: {e}")
                    return sock, False
        return sock, True
    except Exception as e:
        debug_log(f"Handshake excecao: {repr(e)}")
        return sock, False

def obter_socket_para_mx(mx_list, provedor, worker_ctx):
    if not mx_list: return None, None, None
    timeout = get_timeout(provedor)
    pool = worker_ctx.get("transport_pool")
    mx_ip = resolver_hostname_para_ip(mx_list[0])
    if not mx_ip or not pool: return None, None, None
    
    try:
        canal = pool.acquire_channel(mx_ip, 25, timeout=timeout)
        if canal:
            return canal, mx_list[0], "direct_tcpip"
    except: pass
    return None, None, None

def fechar_canal(canal):
    if canal is None: return
    pool = getattr(canal, "_vp_pool", None)
    if pool is not None:
        pool.release_channel(canal)
        return
    try: canal.close()
    except: pass

# --- ARACLOUD & SSH POOL ---
class SSHTransportPool:
    def __init__(self, relay_ip, ssh_connect_kwargs, max_channels_per_transport=20, max_transports=4):
        self.relay_ip = relay_ip
        self.ssh_connect_kwargs = ssh_connect_kwargs
        self.max_channels_per_transport = max_channels_per_transport
        self.max_transports = max_transports
        self._transports = []
        self._condition = threading.Condition(threading.RLock())
        self._channel_leases = {}

    def _create_new_transport(self):
        try:
            client = paramiko.SSHClient()
            client.set_missing_host_key_policy(paramiko.AutoAddPolicy())
            client.connect(hostname=self.relay_ip, **self.ssh_connect_kwargs)
            transport = client.get_transport()
            if transport is None: return None
            transport.set_keepalive(15)
            return {
                "client": client, "transport": transport,
                "semaphore": threading.BoundedSemaphore(self.max_channels_per_transport),
                "active_channels": 0
            }
        except Exception as e:
            debug_log(f"[SSH POOL] Falha ao criar transporte: {e}")
            return None

    def acquire_channel(self, dest_ip, dest_port, timeout=15):
        deadline = time.monotonic() + timeout
        while True:
            with self._condition:
                for slot in self._transports:
                    if slot["transport"] and slot["transport"].is_active():
                        if slot["semaphore"].acquire(blocking=False):
                            slot["active_channels"] += 1
                            try:
                                channel = slot["transport"].open_channel(
                                    kind="direct-tcpip", dest_addr=(dest_ip, dest_port),
                                    src_addr=("127.0.0.1", 0), timeout=timeout
                                )
                                channel.settimeout(timeout)
                                channel._vp_pool = self
                                with self._condition: self._channel_leases[id(channel)] = slot
                                return channel
                            except:
                                slot["semaphore"].release()
                                slot["active_channels"] = max(0, slot["active_channels"] - 1)
                
                if len(self._transports) < self.max_transports:
                    new_slot = self._create_new_transport()
                    if new_slot:
                        self._transports.append(new_slot)
                        new_slot["semaphore"].acquire(blocking=False)
                        new_slot["active_channels"] += 1
                        try:
                            channel = new_slot["transport"].open_channel(
                                kind="direct-tcpip", dest_addr=(dest_ip, dest_port),
                                src_addr=("127.0.0.1", 0), timeout=timeout
                            )
                            channel.settimeout(timeout)
                            channel._vp_pool = self
                            with self._condition: self._channel_leases[id(channel)] = new_slot
                            return channel
                        except:
                            new_slot["semaphore"].release()
                            new_slot["active_channels"] = max(0, new_slot["active_channels"] - 1)
            
            if time.monotonic() >= deadline: return None
            self._condition.wait(timeout=0.5)

    def release_channel(self, channel):
        if channel is None: return
        with self._condition:
            slot = self._channel_leases.pop(id(channel), None)
            try: channel.close()
            except: pass
            if slot:
                slot["semaphore"].release()
                slot["active_channels"] = max(0, slot["active_channels"] - 1)
                self._condition.notify_all()

class AracloudManager:
    def __init__(self):
        self.auth_url = ARACLOUD_AUTH_URL
        self.tokens = {}
        self.compute_urls = {}

    def _carregar_credenciais_hf(self):
        credenciais = {}
        try:
            api = HfApi(token=HF_TOKEN)
            fs = list(api.list_repo_files(repo_id=HF_ARACLOUD_REPO, repo_type="dataset"))
            pastas = sorted({f.split("/")[0] for f in fs if f.startswith("servidor-") and "/" in f})
            for pasta in pastas:
                fcred = pasta + "/credenciais.json"
                fpem = pasta + "/k.pem"
                if fcred in fs and fpem in fs:
                    local_cred = hf_hub_download(repo_id=HF_ARACLOUD_REPO, filename=fcred, repo_type="dataset", token=HF_TOKEN, force_download=True)
                    pem_path = hf_hub_download(repo_id=HF_ARACLOUD_REPO, filename=fpem, repo_type="dataset", token=HF_TOKEN, force_download=True)
                    with open(local_cred, "r", encoding="utf-8") as f: dados = json.load(f)
                    credenciais[pasta] = {"cred": dados, "pem_path": pem_path}
        except Exception as e:
            dizer(f"AVISO: falha ao carregar credenciais: {e}")
        return credenciais

    def _autenticar(self, nome_conta, cred):
        api = cred.get("api", {})
        user = api.get("utilizador") or api.get("user", "")
        password = api.get("password") or api.get("pass", "")
        domain_id = api.get("domain_id", "default")
        project_id = api.get("project_id", "")
        auth_url = (api.get("identity_url") or self.auth_url).rstrip("/")
        
        identity = {"methods": ["password"], "password": {"user": {"name": user, "domain": {"id": domain_id}, "password": password}}}
        try:
            r = requests.post(auth_url + "/auth/tokens", json={"auth": {"identity": identity, "scope": {"project": {"id": project_id}}}}, timeout=30, verify=False)
            if r.status_code in (200, 201):
                token = r.headers.get("X-Subject-Token")
                self.tokens[nome_conta] = token
                catalog = r.json().get("token", {}).get("catalog", [])
                for service in catalog:
                    if service.get("type") == "compute":
                        for ep in service.get("endpoints", []):
                            if ep.get("interface") == "public":
                                self.compute_urls[nome_conta] = ep.get("url", "").rstrip("/")
                                break
                return token
        except Exception as e:
            debug_log(f"aracloud auth {nome_conta}: {e}")
        return None

    def _listar_servidor(self, nome_conta, cred):
        token = self.tokens.get(nome_conta)
        compute_url = self.compute_urls.get(nome_conta)
        if not token or not compute_url: return None
        hostname = cred.get("hostname", "") or cred.get("api", {}).get("name", "")
        try:
            r = requests.get(compute_url + "/servers/detail", headers={"X-Auth-Token": token}, timeout=30, verify=False)
            if r.status_code == 200:
                servers = r.json().get("servers", [])
                for s in servers:
                    if hostname and (s.get("name") == hostname or hostname in s.get("name", "")):
                        return s["id"]
                if servers: return servers[0]["id"]
        except: pass
        return None

    def _ips_publicos_servidor(self, nome_conta, server_id):
        token = self.tokens.get(nome_conta)
        compute_url = self.compute_urls.get(nome_conta)
        if not token or not compute_url: return []
        try:
            r = requests.get(compute_url + "/servers/" + str(server_id), headers={"X-Auth-Token": token}, timeout=30, verify=False)
            if r.status_code == 200:
                sv = r.json().get("server", {})
                ips = [a["addr"] for lst in (sv.get("addresses") or {}).values() for a in lst if a.get("version") == 4]
                return [i for i in ips if ipaddress.ip_address(i).is_global]
        except: pass
        return []

    def _abrir_ssh(self, nome_conta, ip, pem_path):
        if paramiko is None or not pem_path or not os.path.exists(pem_path): return None, None
        for usuario in ("ubuntu", "root"):
            try:
                client = paramiko.SSHClient()
                client.set_missing_host_key_policy(paramiko.AutoAddPolicy())
                client.connect(hostname=ip, username=usuario, key_filename=pem_path, timeout=SSH_CONNECT_TIMEOUT, allow_agent=False, look_for_keys=False)
                return client, usuario
            except: pass
        return None, None

    def inicializar(self):
        credenciais = self._carregar_credenciais_hf()
        dizer(f"Aracloud: {len(credenciais)} contas com credenciais")
        total_ips = 0
        
        for nome_conta, dados in credenciais.items():
            cred = dados["cred"]
            pem_path = dados["pem_path"]
            if not self._autenticar(nome_conta, cred): continue
            server_id = self._listar_servidor(nome_conta, cred)
            if not server_id: continue
            
            ips_base = self._ips_publicos_servidor(nome_conta, server_id)
            for ipb in ips_base:
                cli, usr = self._abrir_ssh(nome_conta, ipb, pem_path)
                if cli is not None:
                    pool = SSHTransportPool(
                        relay_ip=ipb,
                        ssh_connect_kwargs={"username": usr, "key_filename": pem_path, "timeout": SSH_CONNECT_TIMEOUT, "allow_agent": False, "look_for_keys": False}
                    )
                    initial_transport = cli.get_transport()
                    if initial_transport:
                        initial_transport.set_keepalive(15)
                        pool._transports.append({
                            "client": cli, "transport": initial_transport,
                            "semaphore": threading.BoundedSemaphore(pool.max_channels_per_transport),
                            "active_channels": 0
                        })
                    
                    with GLOBAL["aracloud_lock"]:
                        GLOBAL["aracloud_contas"][nome_conta] = {"server_id": server_id, "pem_path": pem_path, "transport_pool": pool, "ip": ipb}
                    with GLOBAL["aracloud_lock"]:
                        if ipb not in GLOBAL["aracloud_ips_ativos"]:
                            GLOBAL["aracloud_ips_ativos"].append(ipb)
                    GLOBAL["aracloud_clients_ssh"][ipb] = cli
                    total_ips += 1
                    dizer(f"✅ IP Primário {ipb} activo em {nome_conta}")
                    break
        return total_ips

    def obter_lista_workers(self):
        workers = []
        with GLOBAL["aracloud_lock"]:
            for i, (nome, estado) in enumerate(GLOBAL["aracloud_contas"].items()):
                pool = estado.get("transport_pool")
                ip = estado.get("ip")
                if not pool or not ip: continue
                workers.append({
                    "worker_id": f"W{i+1:02d}", "ip": ip, "transport_pool": pool,
                    "conta_nome": nome, "idx": i,
                    "conta_dummy": {"identity_id": "validator", "base": "veriscope", "domain": "local", "sender_email": "probe@veriscope.local"}
                })
        return workers

# --- DOWNLOAD DE EMAILS ---
def baixar_todos_emails_paralelo(provedores):
    dizer("A baixar emails dos provedores...")
    os.makedirs(DIR_EMAILS, exist_ok=True)
    try:
        local = snapshot_download(repo_id=HF_TRADER_REPO, repo_type="dataset", token=HF_TOKEN, allow_patterns=["Trader_Emails/**/*.parquet"], local_dir="/content/repo", max_workers=16)
    except Exception as e:
        dizer(f"Erro no snapshot: {e}")
        return

    def processar_prov(prov):
        path_out = os.path.join(DIR_EMAILS, prov + ".txt")
        if os.path.exists(path_out) and os.path.getsize(path_out) > 0: return
        
        parquets = glob.glob(os.path.join(local, "Trader_Emails", prov, "*.parquet"))
        if not parquets: return
        
        temp_path = path_out + ".tmp"
        seen = set()
        with open(temp_path, "w", encoding="utf-8") as fout:
            for pq_file in parquets:
                try:
                    pf = pq.ParquetFile(pq_file)
                    col = next((c for c in pf.schema_arrow.names if c.lower() == "email"), None)
                    if not col: continue
                    for batch in pf.iter_batches(batch_size=50000, columns=[col]):
                        for v in batch.column(0).to_pylist():
                            if v and "@" in str(v):
                                e = str(v).strip().lower()
                                if e not in seen:
                                    seen.add(e)
                                    fout.write(e + "\n")
                except: pass
        os.replace(temp_path, path_out)
        with GLOBAL["workers_lock"]: GLOBAL["emails_read"] += len(seen)

    with concurrent.futures.ThreadPoolExecutor(max_workers=16) as ex:
        ex.map(processar_prov, provedores)
    dizer(f"Download concluído. Emails lidos: {GLOBAL['emails_read']}")

# --- LÓGICA DE VALIDAÇÃO ---
def processar_lote_validacao(batch, prov, mx_list, pool, worker_id, worker_ip):
    sock = None
    try:
        worker_ctx = {"transport_pool": pool, "ip": worker_ip, "worker_id": worker_id}
        sock, mx_host, status = obter_socket_para_mx(mx_list, prov, worker_ctx)
        if not sock: return
        
        conta_dummy = {"identity_id": "validator", "base": "veriscope", "domain": "local"}
        sock, hs_ok = handshake_smtp(sock, conta_dummy, mx_host, worker_id, worker_ip, prov)
        if not hs_ok:
            fechar_canal(sock); return
        
        # MAIL FROM Fallback (Obrigatório pelo SMTP, mas usamos dummies para não sujar o domínio real)
        mail_from_ok = False
        for mf in ["<>", "<probe@veriscope.local>", "<validator@veriscope.local>"]:
            sock.sendall(f"MAIL FROM:{mf}\r\n".encode())
            mr = recv_smtp(sock)
            if mr and mr[0].startswith("250"):
                mail_from_ok = True; break
        
        if not mail_from_ok:
            fechar_canal(sock); return
        
        # RCPT TO
        for email in batch:
            sock.sendall(f"RCPT TO:<{email}>\r\n".encode())
            rr = recv_smtp(sock)
            if rr:
                code = int(rr[0][:3]) if rr[0][:3].isdigit() else 0
                msg = " ".join(rr).lower()
                # Identificar User Unknown
                if code in [550, 551, 553] or "user unknown" in msg or "no such user" in msg or "does not exist" in msg or "invalid recipient" in msg:
                    salvar_unknown(email, prov)
        
        # QUIT (Cortar conexão SEM fazer DATA)
        sock.sendall(b"QUIT\r\n")
        recv_smtp(sock, timeout=3)
    except Exception as e:
        debug_log(f"validacao {prov}: {e}")
    finally:
        if sock: fechar_canal(sock)

def validar_emails_provedor(task):
    prov, mx_list, worker_ctx = task
    worker_id = worker_ctx.get("worker_id", "---")
    worker_ip = worker_ctx.get("ip", "---")
    pool = worker_ctx.get("transport_pool")
    
    path = os.path.join(DIR_EMAILS, prov + ".txt")
    if not os.path.exists(path): return
    
    rcpt_limit = RCPT_LIMITS.get(prov, RCPT_DEFAULT)
    dizer(f"[{worker_id}] Iniciando validação de {prov} (Limite RCPT: {rcpt_limit})")
    
    with GLOBAL["user_unknowns_lock"]:
        known_unknowns = GLOBAL["user_unknowns"].copy()
    
    with open(path, "r", encoding="utf-8", errors="ignore") as f:
        batch = []
        for line in f:
            if GLOBAL.get("emergency_stop"): break
            email = line.strip()
            if not email or "@" not in email: continue
            if email in known_unknowns: continue
            
            batch.append(email)
            if len(batch) >= rcpt_limit:
                processar_lote_validacao(batch, prov, mx_list, pool, worker_id, worker_ip)
                batch = []
        if batch:
            processar_lote_validacao(batch, prov, mx_list, pool, worker_id, worker_ip)
            
    dizer(f"[{worker_id}] Validação de {prov} concluída.")

def worker_loop_validator(worker_ctx, mxs):
    worker_id = worker_ctx.get("worker_id", "---")
    idx = worker_ctx.get("idx", 0)
    todos = list(mxs.keys())
    if not todos: return
    
    rot = idx % len(todos)
    providers_queue = deque(todos[rot:] + todos[:rot])
    
    with GLOBAL["workers_lock"]:
        GLOBAL["workers_ativos"] += 1
        
    try:
        while providers_queue and not GLOBAL.get("emergency_stop"):
            prov = providers_queue.popleft()
            if prov not in mxs or not mxs[prov]: continue
            
            task = (prov, mxs[prov], worker_ctx)
            validar_emails_provedor(task)
            time.sleep(random.uniform(0.5, 2.0))
    finally:
        with GLOBAL["workers_lock"]:
            GLOBAL["workers_ativos"] = max(0, GLOBAL.get("workers_ativos", 0) - 1)

def resolver_mxs_paralelo(provedores):
    dizer(f"A resolver MX de {len(provedores)} provedores...")
    out = {}
    def resolver_mx_um(prov):
        try:
            ans = dns.resolver.resolve(prov, 'MX')
            mxs = sorted([(r.preference, str(r.exchange).rstrip('.')) for r in ans])
            if mxs: return prov, [mm[1] for mm in mxs]
        except: pass
        return prov, None

    with concurrent.futures.ThreadPoolExecutor(max_workers=32) as ex:
        for prov, mxs in ex.map(resolver_mx_um, provedores):
            if mxs: out[prov] = mxs
    return out

def upload_unknowns_hf():
    if not os.path.exists(UNKNOWN_FILE_LOCAL): return
    try:
        api = HfApi(token=HF_TOKEN)
        api.upload_file(path_or_fileobj=UNKNOWN_FILE_LOCAL, path_in_repo="blacklists/user_unknowns_acumulado.csv", repo_id=HF_LOGS_REPO, repo_type="dataset", token=HF_TOKEN)
        dizer(f"✅ USER_UNKNOWNs enviados para HuggingFace ({len(GLOBAL['user_unknowns'])})")
    except Exception as e:
        dizer(f"AVISO: upload de blacklist falhou ({e})")

def main():
    global LOG_FILE, DEBUG_LOG
    reset_global_state()
    os.makedirs(LOG_DIR, exist_ok=True)
    LOG_FILE = os.path.join(LOG_DIR, f"val_{GLOBAL['exec_id']}.txt")
    DEBUG_LOG = os.path.join(LOG_DIR, f"debug_{GLOBAL['exec_id']}.txt")
    
    dizer("VERISCOPE VALIDATOR - APENAS USER UNKNOWNS")
    dizer("SEM DNS, SEM DESEC, SEM ENVIO REAL (DATA)")
    
    # 1. Carregar Unknowns existentes (para não re-validar)
    if os.path.exists(UNKNOWN_FILE_LOCAL):
        try:
            with open(UNKNOWN_FILE_LOCAL, "r", encoding="utf-8", errors="ignore") as f:
                reader = csv.DictReader(f)
                for row in reader:
                    if row and "email" in row and row["email"]:
                        GLOBAL["user_unknowns"].add(row["email"].lower().strip())
            dizer(f"Unknowns anteriores carregados: {len(GLOBAL['user_unknowns'])}")
        except: pass

    # 2. Inicializar Aracloud (11 IPs)
    dizer("FASE 1 - Inicializando Aracloud (IPs Primários)")
    aracloud_mgr = AracloudManager()
    total_ips = aracloud_mgr.inicializar()
    if total_ips == 0:
        dizer("ERRO CRÍTICO: nenhum IP Aracloud com SSH funcional.")
        return
        
    workers_config = aracloud_mgr.obter_lista_workers()
    GLOBAL["workers"] = workers_config
    dizer(f"Workers ativos: {len(workers_config)}")

    # 3. Download de Emails
    dizer("FASE 2 - Download de Emails (Parquets)")
    provedores = list(PROVEDORES_66_TESTADOS)
    baixar_todos_emails_paralelo(provedores)
    
    # 4. Resolver MXs
    dizer("FASE 3 - Resolvendo MXs")
    mxs = resolver_mxs_paralelo(provedores)
    dizer(f"MXs resolvidos: {len(mxs)}")

    # 5. Iniciar Validação Paralela
    dizer("FASE 4 - Iniciando Validação de User Unknowns")
    threads = []
    for wc in workers_config:
        t = threading.Thread(target=worker_loop_validator, args=(wc, mxs), daemon=True)
        threads.append(t)
        t.start()
        
    for t in threads:
        t.join()
        
    dizer(f"Validação concluída. Total de User Unknowns encontrados: {GLOBAL['unknowns_found']}")
    
    # 6. Salvar e Upload
    if os.path.exists(UNKNOWN_FILE_LOCAL):
        shutil.copy(UNKNOWN_FILE_LOCAL, SAIDA_UNKNOWN)
    upload_unknowns_hf()
    
    dizer("FIM DO VALIDATOR")

if __name__ == "__main__":
    main()
