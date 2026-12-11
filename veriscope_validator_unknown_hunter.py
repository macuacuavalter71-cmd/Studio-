# -*- coding: utf-8 -*-
"""
VERISCOPE VALIDATOR - USER_UNKNOWN HUNTER V23.12-LITE
OBJETIVO ÚNICO: Identificar emails inválidos (USER_UNKNOWN) via SMTP Verification.
NÃO ENVIA EMAILS. NÃO ATUALIZA DNS. NÃO USA TOKENS deSEC.
ARQUITETURA: 11 IPs Primários Aracloud | SSH Pool | Bulk DNS | Respeito RCPT_LIMITS
SAÍDA: user_unknowns_acumulado.csv (Local + HF)
"""
import os
import sys
import ssl
import time
import socket
import json
import ipaddress
import subprocess

# --- INSTALAÇÃO DE PACOTES ---
def install_packages():
    pkg_import_map = {
        "requests": "requests", "dnspython": "dns",
        "pandas": "pandas", "pyarrow": "pyarrow",
        "huggingface_hub": "huggingface_hub",
        "psutil": "psutil", "paramiko": "paramiko",
    }
    for pkg, import_name in pkg_import_map.items():
        try:
            __import__(import_name)
        except ImportError:
            subprocess.check_call([sys.executable, "-m", "pip", "install", "-q", pkg])

install_packages()

import logging
for _lg in ["huggingface_hub", "datasets", "fsspec", "httpx", "pyarrow", "urllib3", "asyncio", "filelock", "paramiko"]:
    logging.getLogger(_lg).setLevel(logging.ERROR)

import warnings
warnings.filterwarnings("ignore")

import threading, re, gc, csv
import concurrent.futures, traceback, glob, shutil, random
from datetime import datetime, timezone
from collections import deque
from itertools import islice
import requests, dns.resolver, psutil
import pyarrow.parquet as pq
from huggingface_hub import HfApi, hf_hub_download, snapshot_download

try:
    import paramiko
except ImportError:
    paramiko = None

threading.stack_size(256 * 1024)

# --- DETECÇÃO DE AMBIENTE (Colab vs GitHub Actions) ---
if os.path.exists("/content") and os.access("/content", os.W_OK):
    BASE_DIR = "/content"
    print("[AMBIENTE] Google Colab detectado.")
else:
    BASE_DIR = os.getcwd()
    print(f"[AMBIENTE] GitHub Actions / Local detectado. Base: {BASE_DIR}")

# --- CONFIGURAÇÃO GLOBAL ---
HF_TOKEN = os.environ.get("HF_TOKEN", "").strip()
os.environ["HF_HUB_DISABLE_PROGRESS_BARS"] = "1"
os.environ["TQDM_DISABLE"] = "1"
os.environ["PYTHONUNBUFFERED"] = "1"

HF_LOGS_REPO = "Valter3B/Campaign_Logs"
HF_TRADER_REPO = "Valter3B/Trader_Emails"
HF_ARACLOUD_REPO = "Valter3B/aracloud-servers"

BASE_LOCAL = os.path.join(BASE_DIR, "campaign_validator")
DIR_EMAILS = os.path.join(BASE_DIR, "emails_db")
DIR_ARACLOUD = os.path.join(BASE_DIR, "aracloud")
DIR_REPO = os.path.join(BASE_DIR, "trader_repo")
LOG_DIR = os.path.join(BASE_LOCAL, "logs")

UNKNOWN_FILE_LOCAL = os.path.join(BASE_LOCAL, "user_unknowns_acumulado.csv")
LOG_FILE = os.path.join(LOG_DIR, "validator.log")
DEBUG_LOG = os.path.join(LOG_DIR, "debug.log")
SMTP_RAW_LOG = os.path.join(LOG_DIR, "smtp_raw.txt")

STOP_FILE = "/tmp/veriscope_stop"
MAX_EXECUTION_SECONDS = 5 * 3600 + 40 * 60

# SEMÁFOROS
GLOBAL_CONNECTION_SEMAPHORE = threading.Semaphore(300)
GLOBAL_HF_SEMAPHORE = threading.Semaphore(16)
GLOBAL_FILEWRITE_SEMAPHORE = threading.Semaphore(32)
UNKNOWN_FILE_LOCK = threading.Lock()

# TIMEOUTS
SMTP_TIMEOUT = 15
SMTP_TIMEOUT_ASIATICO = 30
SMTP_RECV_TIMEOUT = 30
SSH_CONNECT_TIMEOUT = 15

# AGUARDAR IPs - TEMPO MÁXIMO (para não ficar em loop infinito)
MAX_WAIT_IPS_SECONDS = 600  # 10 minutos de espera máxima
IP_WAIT_POLL_INTERVAL = 20  # verifica a cada 20s

# LIMITES DE RCPT POR PROVEDOR (do código original)
RCPT_LIMITS = {
    "telkomsa.net": 1715, "rock.com": 2126, "walla.com": 1908,
    "sprintpcs.com": 1000, "pisem.net": 1000, "oranga.fr": 1000,
    "bebo.com": 100, "cemsmail.org": 100, "dreamwiz.com": 100,
    "google.com": 100, "googlemail.com": 100, "youtube.com": 100,
    "bk.ru": 100, "inbox.ru": 100, "list.ru": 100, "mail.ru": 100,
    "ukr.net": 100, "yahoo.co.jp": 100, "nate.com": 77, "yeah.net": 79,
    "telus.net": 75, "student.gccisd.net": 47, "amorki.pl": 67,
    "poczta.onet.pl": 48, "onet.eu": 48, "onet.pl": 48, "op.pl": 48,
    "freemail.hu": 45, "myemailboxmail.com": 50, "trbvm.com": 50,
    "ya.ru": 36, "qq.com": 33, "vip.qq.com": 30, "foxmail.com": 30,
    "naver.com": 29, "eyou.com": 30, "email.cz": 32, "hot.com": 22,
    "breakthru.com": 20, "clear.net.nz": 20, "pchome.com.tw": 20,
    "yandex.com": 16, "poczta.pl": 13, "terra.com.br": 13,
    "yandex.ru": 11, "dodgeit.com": 10,
    "seznam.cz": 2, "gmail.com": 2, "interia.eu": 2, "interia.pl": 2,
    "poczta.fm": 8, "21cn.com": 3, "docomo.ne.jp": 3, "gaggle.net": 1,
}
RCPT_DEFAULT = 50

# PROVEDORES A TESTAR
PROVEDORES_66_TESTADOS = {
    "telkomsa.net", "rock.com", "walla.com", "sprintpcs.com", "pisem.net",
    "oranga.fr", "bebo.com", "cemsmail.org", "dreamwiz.com", "google.com",
    "googlemail.com", "youtube.com", "bk.ru", "inbox.ru", "list.ru",
    "mail.ru", "ukr.net", "yahoo.co.jp", "nate.com", "yeah.net",
    "telus.net", "student.gccisd.net", "amorki.pl", "poczta.onet.pl",
    "onet.eu", "onet.pl", "op.pl", "freemail.hu", "myemailboxmail.com",
    "trbvm.com", "ya.ru", "qq.com", "vip.qq.com", "foxmail.com",
    "naver.com", "eyou.com", "email.cz", "hot.com", "breakthru.com",
    "clear.net.nz", "pchome.com.tw", "yandex.com", "poczta.pl",
    "terra.com.br", "yandex.ru", "dodgeit.com", "seznam.cz", "gmail.com",
    "interia.eu", "interia.pl", "poczta.fm", "libero.it", "virgilio.it",
    "live.co.uk", "yandex.net", "vipmail.net", "clearwire.net", "i.ua",
    "rambler.ru", "love.com", "univision.com", "qip.ru", "21cn.com",
    "docomo.ne.jp", "gaggle.net",
}

PROVEDORES_ASIATICOS = {
    "naver.com", "nate.com", "dreamwiz.com", "qq.com", "foxmail.com",
    "vip.qq.com", "yeah.net", "21cn.com", "eyou.com", "docomo.ne.jp",
    "yahoo.co.jp", "pchome.com.tw",
}

ARACLOUD_AUTH_URL = "https://vhi.servermania.com:5000/v3"

# --- ESTADO GLOBAL ---
GLOBAL = {}
GLOBAL_IP_REG_LOCK = threading.Lock()

def reset_global_state():
    global GLOBAL
    execution_id = "val_" + str(int(time.time())) + "_" + str(random.randint(1000, 9999))
    GLOBAL.clear()
    GLOBAL.update({
        "exec_id": execution_id, "monitor_running": True, "start_time": time.time(),
        "emergency_stop": False,
        "user_unknowns": set(), "user_unknowns_lock": threading.Lock(),
        "unknowns_found_count": 0, "emails_checked_count": 0,
        "aracloud_contas": {}, "aracloud_lock": threading.Lock(),
        "aracloud_ips_ativos": [], "aracloud_clients_ssh": {},
        "offsets_por_provedor": {}, "offsets_lock": threading.Lock(),
        "pq_total": 0, "pq_downloaded": 0, "emails_read": 0,
        "provedor_cooldown": {}, "cooldown_lock": threading.Lock(),
    })
    return execution_id

# --- LOGS ---
def dizer(msg, save=True):
    ts = datetime.now().strftime("%H:%M:%S")
    line = "[" + ts + "] " + str(msg)
    print(line, flush=True)
    if save and os.path.exists(os.path.dirname(LOG_FILE)):
        try:
            with GLOBAL_FILEWRITE_SEMAPHORE:
                with open(LOG_FILE, "a", encoding="utf-8") as f:
                    f.write(line + "\n")
        except: pass

def debug_log(msg):
    if not os.path.exists(os.path.dirname(DEBUG_LOG)): return
    ts = datetime.now().strftime("%H:%M:%S.%f")[:-3]
    try:
        with GLOBAL_FILEWRITE_SEMAPHORE:
            with open(DEBUG_LOG, "a", encoding="utf-8") as f:
                f.write("[" + ts + "] " + str(msg) + "\n")
    except: pass

def smtp_log_raw(worker_id, ip, provedor, msg):
    try:
        if not os.path.exists(LOG_DIR):
            os.makedirs(LOG_DIR, exist_ok=True)
        ts = datetime.now().strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]
        linha = "[" + ts + "] [" + str(worker_id or "---") + "] [" + str(ip or "---") + "] [" + str(provedor or "---") + "] " + str(msg)
        with GLOBAL_FILEWRITE_SEMAPHORE:
            with open(SMTP_RAW_LOG, "a", encoding="utf-8") as f:
                f.write(linha + "\n")
    except Exception as e:
        debug_log("smtp_log_raw: " + str(e))

# --- OFFSET MANAGER (SIMPLES, SEM CHECKPOINTS GERAIS) ---
CP_OFFSETS = os.path.join(BASE_LOCAL, "cp_offsets_validator.json")

def salvar_offset(provedor, offset):
    with GLOBAL["offsets_lock"]:
        GLOBAL["offsets_por_provedor"][provedor] = offset
    try:
        with open(CP_OFFSETS, "w") as f:
            json.dump(GLOBAL["offsets_por_provedor"], f)
    except: pass

def carregar_offsets():
    if os.path.exists(CP_OFFSETS):
        try:
            with open(CP_OFFSETS, "r") as f:
                data = json.load(f)
                with GLOBAL["offsets_lock"]:
                    GLOBAL["offsets_por_provedor"].update(data)
            dizer(f"  Offsets carregados para {len(data)} provedores")
        except: pass

# --- USER UNKNOWN MANAGER ---
def carregar_unknowns_existentes():
    dizer("A carregar blacklist de USER_UNKNOWN existente...")
    count = 0
    # Local
    if os.path.exists(UNKNOWN_FILE_LOCAL):
        try:
            with open(UNKNOWN_FILE_LOCAL, "r", encoding="utf-8", errors="ignore") as f:
                reader = csv.DictReader(f)
                for row in reader:
                    if row and "email" in row:
                        GLOBAL["user_unknowns"].add(row["email"].lower().strip())
                        count += 1
        except: pass
    
    # HF (Backup)
    try:
        local = hf_hub_download(repo_id=HF_LOGS_REPO, filename="blacklists/user_unknowns_acumulado.csv", 
                                repo_type="dataset", token=HF_TOKEN, force_download=True)
        if local and os.path.exists(local):
            shutil.copy(local, UNKNOWN_FILE_LOCAL)
            with open(UNKNOWN_FILE_LOCAL, "r", encoding="utf-8", errors="ignore") as f:
                reader = csv.DictReader(f)
                for row in reader:
                    if row and "email" in row:
                        GLOBAL["user_unknowns"].add(row["email"].lower().strip())
    except Exception as e:
        dizer(f"  ℹ️ Ficheiro HF ainda não existe (normal na 1ª execução): {str(e)[:80]}")
    
    dizer(f"  ✅ {len(GLOBAL['user_unknowns'])} emails inválidos já conhecidos carregados.")

def salvar_unknown(email, provedor):
    email = email.lower().strip()
    if not email or "@" not in email: return
    
    with GLOBAL["user_unknowns_lock"]:
        if email in GLOBAL["user_unknowns"]: return
        GLOBAL["user_unknowns"].add(email)
        GLOBAL["unknowns_found_count"] += 1
        
        try:
            with UNKNOWN_FILE_LOCK:
                os.makedirs(os.path.dirname(UNKNOWN_FILE_LOCAL), exist_ok=True)
                file_exists = os.path.exists(UNKNOWN_FILE_LOCAL) and os.path.getsize(UNKNOWN_FILE_LOCAL) > 0
                with open(UNKNOWN_FILE_LOCAL, "a", encoding="utf-8", newline="") as f:
                    writer = csv.writer(f)
                    if not file_exists:
                        writer.writerow(["email", "provedor", "primeiro_visto", "vezes_rejeitado"])
                    writer.writerow([email, provedor, datetime.now().isoformat(), 1])
        except Exception as e:
            debug_log(f"salvar_unknown: {e}")

def upload_unknowns_hf():
    if not os.path.exists(UNKNOWN_FILE_LOCAL): return
    try:
        api = HfApi(token=HF_TOKEN)
        api.upload_file(path_or_fileobj=UNKNOWN_FILE_LOCAL, 
                        path_in_repo="blacklists/user_unknowns_acumulado.csv", 
                        repo_id=HF_LOGS_REPO, repo_type="dataset", token=HF_TOKEN)
        dizer(f"  📤 USER_UNKNOWNs enviados para HF ({len(GLOBAL['user_unknowns'])} total)")
    except Exception as e:
        dizer(f"  ⚠️ Falha upload HF: {str(e)[:80]}")

# --- REDE E SMTP ---
_HOSTNAME_IP_CACHE = {}
_HOSTNAME_IP_CACHE_LOCK = threading.Lock()

def resolver_hostname_para_ip(hostname):
    if not hostname: return None
    try:
        ipaddress.ip_address(hostname)
        return hostname
    except ValueError:
        pass
    with _HOSTNAME_IP_CACHE_LOCK:
        entry = _HOSTNAME_IP_CACHE.get(hostname)
        if entry:
            ip, ts = entry
            if time.time() - ts < 300:
                return ip
    try:
        ip = socket.gethostbyname(hostname)
        with _HOSTNAME_IP_CACHE_LOCK:
            _HOSTNAME_IP_CACHE[hostname] = (ip, time.time())
        return ip
    except:
        try:
            answers = dns.resolver.resolve(hostname, 'A')
            if answers:
                ip = str(answers[0])
                with _HOSTNAME_IP_CACHE_LOCK:
                    _HOSTNAME_IP_CACHE[hostname] = (ip, time.time())
                return ip
        except:
            pass
    return None

def get_timeout(provedor):
    return SMTP_TIMEOUT_ASIATICO if provedor in PROVEDORES_ASIATICOS else SMTP_TIMEOUT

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
            data = sock.recv(65536)
        except socket.timeout: break
        except: break
        if not data: break
        buf += data
        while b"\r\n" in buf:
            ln, buf = buf.split(b"\r\n", 1)
            lines.append(ln.decode(errors="ignore"))
        if lines:
            m = re.match(r"^(\d{3})([- ]?)(.*)$", lines[-1])
            if m and m.group(2) != "-": break
    return lines

def classificar_resposta_smtp(smtp_code, smtp_message):
    code = int(smtp_code) if smtp_code else 0
    msg_low = str(smtp_message or "").lower()
    
    if 200 <= code < 300: return "ACEITE"
    if code == 550 or code == 551 or code == 553:
        if any(kw in msg_low for kw in ["user unknown", "no such user", "does not exist", "invalid recipient", "mailbox not found", "unknown user", "recipient rejected", "account not found"]):
            return "USER_UNKNOWN"
        return "PERMANENTE_OUTRO"
    if 500 <= code < 600: return "PERMANENTE_OUTRO"
    if 400 <= code < 500: return "TEMPORARIO"
    return "DESCONHECIDO"

def criar_contexto_tls():
    ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    ctx.check_hostname = False
    ctx.verify_mode = ssl.CERT_NONE
    try: ctx.set_ciphers("DEFAULT:@SECLEVEL=1")
    except: pass
    return ctx

# --- SSH POOL (ARAcloud) ---
class SSHTransportPool:
    def __init__(self, relay_ip, ssh_connect_kwargs, max_channels=20):
        self.relay_ip = relay_ip
        self.ssh_connect_kwargs = ssh_connect_kwargs
        self.max_channels = max_channels
        self._transports = []
        self._lock = threading.Lock()
        self._sem = threading.BoundedSemaphore(max_channels)

    def _create_transport(self):
        try:
            client = paramiko.SSHClient()
            client.set_missing_host_key_policy(paramiko.AutoAddPolicy())
            client.connect(hostname=self.relay_ip, **self.ssh_connect_kwargs)
            transport = client.get_transport()
            transport.set_keepalive(15)
            return {"client": client, "transport": transport}
        except: return None

    def acquire_channel(self, dest_ip, dest_port, timeout=15):
        if not self._sem.acquire(timeout=timeout): return None
        slot = None
        with self._lock:
            for t in self._transports:
                if t["transport"] and t["transport"].is_active():
                    slot = t
                    break
            if not slot and len(self._transports) < 4:
                new_t = self._create_transport()
                if new_t:
                    self._transports.append(new_t)
                    slot = new_t
        
        if not slot:
            self._sem.release()
            return None

        try:
            chan = slot["transport"].open_channel("direct-tcpip", (dest_ip, dest_port), ("127.0.0.1", 0), timeout=timeout)
            chan.settimeout(timeout)
            chan._pool = self
            chan._slot = slot
            return chan
        except:
            self._sem.release()
            return None

    def release_channel(self, chan):
        try: chan.close()
        except: pass
        try: self._sem.release()
        except: pass

def ip_publico_valido(ip):
    if not ip: return False
    ip_str = str(ip).strip()
    if not re.match(r'^[\d.]+$', ip_str): return False
    try:
        partes = [int(p) for p in ip_str.split(".")]
    except: return False
    if len(partes) != 4: return False
    for p in partes:
        if p < 0 or p > 255: return False
    a, b = partes[0], partes[1]
    if a in (0, 10, 127, 255): return False
    if a == 172 and 16 <= b <= 31: return False
    if a == 192 and b == 168: return False
    if a == 169 and b == 254: return False
    if a >= 224: return False
    if a == 100 and 64 <= b <= 127: return False
    return True

class AracloudManager:
    def __init__(self):
        self.auth_url = ARACLOUD_AUTH_URL
        self.tokens = {}
        self.compute_urls = {}

    def _carregar_credenciais_hf(self):
        os.makedirs(DIR_ARACLOUD, exist_ok=True)
        credenciais = {}
        try:
            api = HfApi(token=HF_TOKEN)
            fs = list(api.list_repo_files(repo_id=HF_ARACLOUD_REPO, repo_type="dataset"))
            pastas = sorted({f.split("/")[0] for f in fs if f.startswith("servidor-") and "/" in f})
            for pasta in pastas:
                fcred = pasta + "/credenciais.json"
                fpem = pasta + "/k.pem"
                if fcred in fs and fpem in fs:
                    local_cred = hf_hub_download(repo_id=HF_ARACLOUD_REPO, filename=fcred, repo_type="dataset", token=HF_TOKEN)
                    local_pem = hf_hub_download(repo_id=HF_ARACLOUD_REPO, filename=fpem, repo_type="dataset", token=HF_TOKEN)
                    with open(local_cred, "r") as f: credenciais[pasta] = {"cred": json.load(f), "pem_path": local_pem}
        except Exception as e:
            dizer(f"  ⚠️ Erro ao carregar credenciais HF: {str(e)[:100]}")
        return credenciais

    def _autenticar(self, nome, cred):
        api = cred.get("api", {})
        user = api.get("utilizador") or api.get("user")
        pwd = api.get("password") or api.get("pass")
        if not user or not pwd: return None
        identity = {"methods": ["password"], "password": {"user": {"name": user, "password": pwd}}}
        try:
            r = requests.post(self.auth_url + "/auth/tokens", json={"auth": identity}, timeout=30, verify=False)
            if r.status_code in (200, 201):
                self.tokens[nome] = r.headers.get("X-Subject-Token")
                for s in r.json().get("token", {}).get("catalog", []):
                    if s.get("type") == "compute":
                        for ep in s.get("endpoints", []):
                            if ep.get("interface") == "public":
                                self.compute_urls[nome] = ep.get("url")
                return self.tokens[nome]
        except: pass
        return None

    def _abrir_ssh(self, ip, pem_path):
        if paramiko is None or not pem_path: return None, None
        for usuario in ("ubuntu", "root"):
            try:
                client = paramiko.SSHClient()
                client.set_missing_host_key_policy(paramiko.AutoAddPolicy())
                client.connect(hostname=ip, username=usuario, key_filename=pem_path, 
                             timeout=SSH_CONNECT_TIMEOUT, allow_agent=False, look_for_keys=False)
                return client, usuario
            except: pass
        return None, None

    def inicializar(self):
        dizer("🚀 A inicializar Aracloud (SSH + IPs Primários)...")
        creds = self._carregar_credenciais_hf()
        dizer(f"  Credenciais encontradas: {len(creds)} contas")
        total_ips = 0
        
        for nome, dados in creds.items():
            if GLOBAL.get("emergency_stop"): break
            if not self._autenticar(nome, dados["cred"]): 
                dizer(f"  ⚠️ {nome}: falha autenticação")
                continue
            comp_url = self.compute_urls.get(nome)
            if not comp_url: continue
            
            try:
                r = requests.get(comp_url + "/servers/detail", 
                               headers={"X-Auth-Token": self.tokens[nome]}, 
                               timeout=30, verify=False)
                servers = r.json().get("servers", [])
                if not servers: continue
                srv = servers[0]
                ips = [a["addr"] for lst in srv.get("addresses", {}).values() 
                       for a in lst if a.get("version") == 4 and ip_publico_valido(a["addr"])]
                
                for ip in ips:
                    client, usuario = self._abrir_ssh(ip, dados["pem_path"])
                    if client is None: continue
                    
                    pool = SSHTransportPool(ip, {"username": usuario, "key_filename": dados["pem_path"], 
                                                "timeout": SSH_CONNECT_TIMEOUT, "allow_agent": False, 
                                                "look_for_keys": False})
                    pool._transports.append({"client": client, "transport": client.get_transport()})
                    
                    with GLOBAL["aracloud_lock"]:
                        GLOBAL["aracloud_contas"][nome] = {"pool": pool, "ip": ip, "client": client, "usuario": usuario}
                        GLOBAL["aracloud_ips_ativos"].append(ip)
                        GLOBAL["aracloud_clients_ssh"][ip] = client
                    total_ips += 1
                    dizer(f"  ✅ IP {ip} ({nome}) conectado via SSH")
                    break # 1 IP por conta
            except Exception as e:
                debug_log(f"aracloud {nome}: {e}")
        return total_ips

# --- DOWNLOAD DE EMAILS (PARQUETS) ---
def baixar_emails_provedores(provedores):
    dizer(f"📥 A baixar emails para {len(provedores)} provedores...")
    os.makedirs(DIR_EMAILS, exist_ok=True)
    os.makedirs(DIR_REPO, exist_ok=True)
    
    # Snapshot download
    try:
        snapshot_download(repo_id=HF_TRADER_REPO, repo_type="dataset", token=HF_TOKEN, 
                          allow_patterns=["Trader_Emails/**/*.parquet"], local_dir=DIR_REPO,
                          max_workers=16)
        dizer(f"  ✅ Snapshot baixado em {DIR_REPO}")
    except Exception as e:
        dizer(f"  ⚠️ Snapshot falhou: {str(e)[:100]}")

    for prov in provedores:
        path_txt = os.path.join(DIR_EMAILS, prov + ".txt")
        if os.path.exists(path_txt) and os.path.getsize(path_txt) > 0:
            continue # Já existe
            
        dizer(f"  Processando {prov}...")
        
        # Procurar parquets no snapshot
        parquets = glob.glob(os.path.join(DIR_REPO, "Trader_Emails", prov, "*.parquet"))
        
        emails = set()
        for pq_file in parquets:
            try:
                pf = pq.ParquetFile(pq_file)
                for batch in pf.iter_batches(columns=["email"]):
                    for val in batch.column(0).to_pylist():
                        if val and "@" in str(val):
                            emails.add(str(val).strip().lower())
            except Exception as e:
                debug_log(f"parquet {pq_file}: {e}")
        
        if emails:
            with open(path_txt, "w", encoding="utf-8") as f:
                f.write("\n".join(emails))
            dizer(f"    ✅ {prov}: {len(emails)} emails extraídos")
            GLOBAL["emails_read"] += len(emails)

# --- VALIDAÇÃO SMTP (CORE DO SCRIPT) ---
def validar_batch_emails(worker_ctx, provedor, mx_host, batch_emails):
    ip = worker_ctx["ip"]
    pool = worker_ctx["pool"]
    worker_id = worker_ctx.get("worker_id", "?")
    unknowns_found = 0
    
    mx_ip = resolver_hostname_para_ip(mx_host)
    if not mx_ip: return 0
    
    chan = None
    try:
        chan = pool.acquire_channel(mx_ip, 25, timeout=15)
        if not chan:
            smtp_log_raw(worker_id, ip, provedor, "🛑 Pool exhausted")
            return 0
        
        # Banner
        banner = recv_smtp(chan, 10)
        if not banner or not banner[0].startswith("220"):
            smtp_log_raw(worker_id, ip, provedor, f"🛑 Banner inválido: {banner[:1] if banner else 'vazio'}")
            return 0
            
        # 1º EHLO
        chan.sendall(f"EHLO check.{provedor}\r\n".encode())
        ehlo_resp = recv_smtp(chan)
        if not ehlo_resp or not ehlo_resp[0].startswith("250"):
            smtp_log_raw(worker_id, ip, provedor, f"🛑 EHLO rejeitado: {ehlo_resp[:1] if ehlo_resp else 'vazio'}")
            return 0
            
        # STARTTLS (opcional)
        ehlo_text = " ".join(ehlo_resp).upper()
        if "STARTTLS" in ehlo_text:
            chan.sendall(b"STARTTLS\r\n")
            tls_resp = recv_smtp(chan)
            if tls_resp and tls_resp[0].startswith("220"):
                try:
                    ctx = criar_contexto_tls()
                    chan = ctx.wrap_socket(chan, server_hostname=mx_host)
                    chan.sendall(f"EHLO check.{provedor}\r\n".encode())
                    ehlo2_resp = recv_smtp(chan)
                    if not ehlo2_resp or not ehlo2_resp[0].startswith("250"):
                        smtp_log_raw(worker_id, ip, provedor, "🛑 2º EHLO pós-TLS rejeitado")
                        return 0
                except Exception as e:
                    smtp_log_raw(worker_id, ip, provedor, f"⚠️ TLS falhou: {str(e)[:60]}")
                    return 0
        
        # MAIL FROM:<> (Null Sender - OBRIGATÓRIO antes de RCPT TO)
        # Isto NÃO envia email, apenas inicia a transação SMTP para permitir RCPT TO
        chan.sendall(b"MAIL FROM:<>\r\n")
        mf_resp = recv_smtp(chan)
        if not mf_resp or not mf_resp[0].startswith("250"):
            # Fallback: alguns servidores rejeitam null sender
            chan.sendall(b"MAIL FROM:<verify@check.local>\r\n")
            mf_resp = recv_smtp(chan)
            if not mf_resp or not mf_resp[0].startswith("250"):
                smtp_log_raw(worker_id, ip, provedor, f"🛑 MAIL FROM rejeitado: {mf_resp[:1] if mf_resp else 'vazio'}")
                return 0

        # RCPT TO Loop
        for email in batch_emails:
            if GLOBAL.get("emergency_stop"): break
            
            # Skip se já sabemos que é unknown
            if email in GLOBAL["user_unknowns"]: continue
            
            GLOBAL["emails_checked_count"] += 1
            
            chan.sendall(f"RCPT TO:<{email}>\r\n".encode())
            rr = recv_smtp(chan, 10)
            
            if rr:
                code_str = rr[0][:3] if rr[0] else ""
                code = int(code_str) if code_str.isdigit() else 0
                msg = " ".join(rr)
                status = classificar_resposta_smtp(code, msg)
                
                smtp_log_raw(worker_id, ip, provedor, f"  RCPT {email}: {code} {status}")
                
                if status == "USER_UNKNOWN":
                    salvar_unknown(email, provedor)
                    unknowns_found += 1
                elif status == "ACEITE":
                    pass # Email válido, não fazer nada
                elif status == "TEMPORARIO":
                    pass # Greylist/Temp, ignorar
                else:
                    pass # Outros erros permanentes
                    
            time.sleep(0.1) # Pequeno delay
            
        # QUIT - NÃO enviar DATA, apenas terminar
        try:
            chan.sendall(b"RSET\r\n")  # Reset da transação (aborta sem enviar)
            recv_smtp(chan, 3)
            chan.sendall(b"QUIT\r\n")
            recv_smtp(chan, 3)
        except: pass
            
    except Exception as e:
        debug_log(f"validar_batch {provedor}: {e}")
    finally:
        if chan:
            try: pool.release_channel(chan)
            except: pass
            
    return unknowns_found

# --- WORKER LOOP ---
def worker_loop_validacao(worker_ctx, provedores, mxs_map):
    worker_id = worker_ctx.get("worker_id", "W?")
    ip = worker_ctx.get("ip", "?")
    dizer(f"  🚀 Worker {worker_id} ({ip}) iniciado para validação.")
    
    prov_queue = list(provedores)
    random.shuffle(prov_queue)
    
    ciclos_sem_acao = 0
    
    while prov_queue and not GLOBAL.get("emergency_stop"):
        prov = prov_queue.pop(0)
        if prov not in mxs_map: continue
        
        # Cooldown check
        with GLOBAL["cooldown_lock"]:
            if GLOBAL["provedor_cooldown"].get(prov, 0) > time.time():
                prov_queue.append(prov)
                continue
        
        path_txt = os.path.join(DIR_EMAILS, prov + ".txt")
        if not os.path.exists(path_txt): continue
        
        # Offset
        with GLOBAL["offsets_lock"]:
            offset = GLOBAL["offsets_por_provedor"].get(prov, 0)
            
        total_lines = sum(1 for _ in open(path_txt, "r", encoding="utf-8", errors="ignore"))
        if offset >= total_lines: continue # Terminado
        
        # Batch size limitado por provedor
        rcpt_limit = RCPT_LIMITS.get(prov, RCPT_DEFAULT)
        batch_size = min(rcpt_limit, 100)  # Máximo 100 por conexão para validação
        
        emails_batch = []
        with open(path_txt, "r", encoding="utf-8", errors="ignore") as f:
            for _ in range(offset): f.readline()
            for line in islice(f, batch_size * 2):
                email = line.strip().lower()
                if email and "@" in email and email not in GLOBAL["user_unknowns"]:
                    emails_batch.append(email)
                    if len(emails_batch) >= batch_size: break
        
        if not emails_batch:
            salvar_offset(prov, total_lines)
            ciclos_sem_acao += 1
            if ciclos_sem_acao > len(provedores) * 2:
                time.sleep(10)
                ciclos_sem_acao = 0
            continue
            
        mx_list = mxs_map[prov]
        mx_host = mx_list[0]
        
        found = validar_batch_emails(worker_ctx, prov, mx_host, emails_batch)
        
        novo_offset = offset + len(emails_batch)
        salvar_offset(prov, novo_offset)
        
        if found > 0:
            dizer(f"  🔍 {worker_id} [{prov}]: +{found} Unknowns (Total: {len(GLOBAL['user_unknowns'])})")
            ciclos_sem_acao = 0
        
        # Re-enfileirar se não acabou
        if novo_offset < total_lines:
            prov_queue.append(prov)
        else:
            dizer(f"  ✅ {worker_id} [{prov}]: Concluído ({total_lines} emails)")
            
        time.sleep(1) # Pausa entre batches

# --- MAIN ---
def main():
    execution_id = reset_global_state()
    os.makedirs(LOG_DIR, exist_ok=True)
    os.makedirs(BASE_LOCAL, exist_ok=True)
    os.makedirs(DIR_EMAILS, exist_ok=True)
    
    # Inicializar ficheiros de log
    for fp in [LOG_FILE, DEBUG_LOG, SMTP_RAW_LOG]:
        open(fp, "w", encoding="utf-8").close()
    
    dizer("="*70)
    dizer("VERISCOPE VALIDATOR - USER_UNKNOWN HUNTER (V23.12-LITE)")
    dizer(f"EXEC_ID: {execution_id}")
    dizer(f"BASE_DIR: {BASE_DIR}")
    dizer("="*70)
    
    # 1. Carregar Unknowns existentes (para não re-testar)
    carregar_unknowns_existentes()
    carregar_offsets()
    
    # 2. Inicializar Aracloud (SSH) - COM TIMEOUT MÁXIMO
    dizer("🌐 A inicializar Aracloud (SSH + IPs Primários)...")
    mgr = AracloudManager()
    
    # Usar thread para inicializar IPs em background enquanto fazemos outras coisas
    ips_init_thread = threading.Thread(target=lambda: mgr.inicializar(), daemon=True)
    ips_init_thread.start()
    
    # Resolver MX em paralelo enquanto os IPs conectam
    dizer("🌐 A resolver MX dos 66 provedores...")
    mxs_map = {}
    def resolver_mx_um(prov):
        try:
            ans = dns.resolver.resolve(prov, 'MX')
            mxs = sorted([(r.preference, str(r.exchange).rstrip('.')) for r in ans])
            if mxs: return prov, [m[1] for m in mxs]
        except: pass
        return prov, None
    
    with concurrent.futures.ThreadPoolExecutor(max_workers=32) as ex:
        for prov, mxs in ex.map(resolver_mx_um, PROVEDORES_66_TESTADOS):
            if mxs: mxs_map[prov] = mxs
    dizer(f"  ✅ {len(mxs_map)} provedores com MX resolvido.")
    
    # 3. Baixar emails enquanto IPs ainda estão a conectar
    dizer("📥 A baixar emails (Parquets)...")
    baixar_emails_provedores(list(mxs_map.keys()))
    
    # 4. AGUARDAR IPs COM TIMEOUT MÁXIMO (não entra em loop infinito)
    dizer(f"⏳ A aguardar IPs Aracloud (máximo {MAX_WAIT_IPS_SECONDS}s)...")
    start_wait = time.time()
    while True:
        elapsed = time.time() - start_wait
        with GLOBAL_IP_REG_LOCK:
            n_ips = len(GLOBAL["aracloud_ips_ativos"])
        
        if n_ips >= 1:
            dizer(f"  ✅ {n_ips} IPs disponíveis após {elapsed:.0f}s - a prosseguir")
            break
        if elapsed >= MAX_WAIT_IPS_SECONDS:
            dizer(f"  ⚠️ TIMEOUT: {elapsed:.0f}s atingidos. IPs disponíveis: {n_ips}")
            if n_ips == 0:
                dizer("  ❌ ERRO: Nenhum IP Aracloud disponível. A terminar.")
                return
            break
        dizer(f"  ... {n_ips} IPs até agora ({elapsed:.0f}s / {MAX_WAIT_IPS_SECONDS}s)")
        time.sleep(IP_WAIT_POLL_INTERVAL)
    
    # 5. Preparar Workers com os IPs disponíveis
    workers = []
    with GLOBAL["aracloud_lock"]:
        for i, (nome, estado) in enumerate(GLOBAL["aracloud_contas"].items()):
            if not estado.get("pool"): continue
            workers.append({
                "worker_id": f"W{i+1:02d}",
                "ip": estado["ip"],
                "pool": estado["pool"],
                "conta": nome
            })
    
    if not workers:
        dizer("  ❌ ERRO: Nenhum worker com SSH pool disponível.")
        return
    
    dizer(f"👷 {len(workers)} workers prontos (10, 11 ou qualquer número é aceite).")
    
    # 6. Iniciar Validação
    dizer("🚀 INICIANDO VALIDAÇÃO SMTP (Sem envio de DATA)...")
    threads = []
    for w in workers:
        t = threading.Thread(target=worker_loop_validacao, 
                           args=(w, list(mxs_map.keys()), mxs_map), 
                           daemon=True)
        threads.append(t)
        t.start()
        
    # Monitor
    last_upload = time.time()
    try:
        while any(t.is_alive() for t in threads):
            time.sleep(30)
            n_uk = len(GLOBAL['user_unknowns'])
            n_checked = GLOBAL['emails_checked_count']
            dizer(f"  📊 Status: {n_uk} Unknowns | {n_checked:,} Verificados | {len(workers)} workers")
            
            # Upload periódico a cada 10 minutos
            if time.time() - last_upload > 600:
                upload_unknowns_hf()
                last_upload = time.time()
                
    except KeyboardInterrupt:
        GLOBAL["emergency_stop"] = True
        dizer("⛔ Interrupção manual detectada.")
        
    # Final
    dizer("🏁 VALIDAÇÃO CONCLUÍDA.")
    upload_unknowns_hf()
    dizer(f"  ✅ Total de USER_UNKNOWN encontrados: {len(GLOBAL['user_unknowns']):,}")
    dizer(f"  📄 Ficheiro: {UNKNOWN_FILE_LOCAL}")
    dizer(f"  🔍 Total de emails verificados: {GLOBAL['emails_checked_count']:,}")
    dizer("="*70)
    dizer("FIM DA EXECUÇÃO")

if __name__ == "__main__":
    try:
        main()
    except Exception as e:
        print(f"❌ ERRO CRÍTICO: {e}")
        traceback.print_exc()
        sys.exit(1)
