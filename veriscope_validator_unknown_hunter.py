# -*- coding: utf-8 -*-
"""
VERISCOPE VALIDATOR V23.12 - MODO USER_UNKNOWN HUNTER
OBJETIVO: Identificar emails inválidos (USER_UNKNOWN) via SMTP Verification (sem envio de DATA).
ARQUITETURA: 11 IPs Primários Aracloud | SSH Pool | Respeito RCPT_LIMITS | Bulk DNS (Download)
SAÍDA: user_unknowns_acumulado.csv (Local + HF) para ser usado pelo script de envio real.
"""
import os
import sys
import ssl
import time
import socket
import json
import tempfile
import base64
import ipaddress
import re
import csv
import glob
import shutil
import random
import threading
import traceback
import concurrent.futures
from datetime import datetime, timezone
from collections import deque
from itertools import islice
import subprocess

# --- INSTALAÇÃO DE PACOTES ---
def install_packages():
    pkg_import_map = {
        "requests": "requests", "dnspython": "dns", "cryptography": "cryptography",
        "pandas": "pandas", "pyarrow": "pyarrow", "huggingface_hub": "huggingface_hub",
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

import requests, dns.resolver, psutil, pyarrow.parquet as pq, paramiko
from huggingface_hub import HfApi, hf_hub_download, snapshot_download

# --- CONFIGURAÇÃO GLOBAL ---
HF_TOKEN = os.environ.get("HF_TOKEN", "").strip()
os.environ["HF_HUB_DISABLE_PROGRESS_BARS"] = "1"
os.environ["TQDM_DISABLE"] = "1"
os.environ["PYTHONUNBUFFERED"] = "1"

HF_LOGS_REPO = "Valter3B/Campaign_Logs"
HF_TRADER_REPO = "Valter3B/Trader_Emails"
HF_ARACLOUD_REPO = "Valter3B/aracloud-servers"

BASE_LOCAL = "/content/campaign_validator"
DIR_EMAILS = "/content/emails_db"
DIR_ARACLOUD = "/content/aracloud"
LOG_DIR = os.path.join(BASE_LOCAL, "logs")
UNKNOWN_FILE_LOCAL = os.path.join(BASE_LOCAL, "user_unknowns_acumulado.csv")
CP_FASES = os.path.join(BASE_LOCAL, "cp_fases.json")
CP_OFFSETS = os.path.join(BASE_LOCAL, "cp_offsets.json")
CP_CONFIG = os.path.join(BASE_LOCAL, "cp_config.json")

STOP_FILE = "/tmp/veriscope_stop"
MAX_EXECUTION_SECONDS = 5 * 3600 + 40 * 60

# SEMÁFOROS
GLOBAL_CONNECTION_SEMAPHORE = threading.Semaphore(300)
GLOBAL_HF_SEMAPHORE = threading.Semaphore(16)
GLOBAL_FILEWRITE_SEMAPHORE = threading.Semaphore(32)
UNKNOWN_FILE_LOCK = threading.Lock()

# LIMITES E PROVEDORES
SMTP_TIMEOUT = 15
SMTP_TIMEOUT_ASIATICO = 30
SMTP_RECV_TIMEOUT = 30
SSH_CONNECT_TIMEOUT = 15

# Limites de RCPT por provedor (Crucial para não ser banido)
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
LOG_FILE = None
DEBUG_LOG = None

def reset_global_state():
    global GLOBAL
    execution_id = "val_" + str(int(time.time())) + "_" + str(random.randint(1000, 9999))
    GLOBAL.clear()
    GLOBAL.update({
        "exec_id": execution_id, "monitor_running": True, "start_time": time.time(),
        "emergency_stop": False, "fase_atual": "INICIO",
        "user_unknowns": set(), "user_unknowns_lock": threading.Lock(),
        "unknowns_found_count": 0, "emails_checked_count": 0,
        "aracloud_contas": {}, "aracloud_lock": threading.Lock(),
        "aracloud_ips_ativos": [], "aracloud_clients_ssh": {},
        "workers": [], "workers_lock": threading.Lock(), "workers_ativos": 0,
        "offsets_por_provedor": {}, "offsets_lock": threading.Lock(),
        "mx_cache": {}, "mx_lock": threading.Lock(),
        "pq_total": 0, "pq_downloaded": 0, "emails_read": 0,
    })
    return execution_id

def dizer(msg, save=True):
    ts = datetime.now().strftime("%H:%M:%S")
    line = "[" + ts + "] " + str(msg)
    print(line, flush=True)
    if save and LOG_FILE:
        try:
            with open(LOG_FILE, "a", encoding="utf-8") as f:
                f.write(line + "\n")
        except: pass

def debug_log(msg):
    if not DEBUG_LOG: return
    ts = datetime.now().strftime("%H:%M:%S.%f")[:-3]
    try:
        with open(DEBUG_LOG, "a", encoding="utf-8") as f:
            f.write("[" + ts + "] " + str(msg) + "\n")
    except: pass

# --- CHECKPOINT SIMPLES ---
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
    except: pass
    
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
def resolver_hostname_para_ip(hostname):
    try:
        ipaddress.ip_address(hostname)
        return hostname
    except ValueError:
        try:
            return socket.gethostbyname(hostname)
        except:
            try:
                ans = dns.resolver.resolve(hostname, 'A')
                return str(ans[0])
            except: return None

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
                    local_cred = hf_hub_download(repo_id=HF_ARACLOUD_REPO, filename=fcred, repo_type="dataset", token=HF_TOKEN)
                    local_pem = hf_hub_download(repo_id=HF_ARACLOUD_REPO, filename=fpem, repo_type="dataset", token=HF_TOKEN)
                    with open(local_cred, "r") as f: credenciais[pasta] = {"cred": json.load(f), "pem_path": local_pem}
        except: pass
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

    def inicializar(self):
        dizer("🚀 A inicializar Aracloud (SSH + IPs Primários)...")
        creds = self._carregar_credenciais_hf()
        total_ips = 0
        
        for nome, dados in creds.items():
            if not self._autenticar(nome, dados["cred"]): continue
            comp_url = self.compute_urls.get(nome)
            if not comp_url: continue
            
            try:
                r = requests.get(comp_url + "/servers/detail", headers={"X-Auth-Token": self.tokens[nome]}, timeout=30, verify=False)
                servers = r.json().get("servers", [])
                if not servers: continue
                srv = servers[0]
                ips = [a["addr"] for lst in srv.get("addresses", {}).values() for a in lst if a.get("version") == 4]
                
                for ip in ips:
                    if ip.startswith("10.") or ip.startswith("192.168."): continue
                    # Testar SSH
                    try:
                        client = paramiko.SSHClient()
                        client.set_missing_host_key_policy(paramiko.AutoAddPolicy())
                        client.connect(hostname=ip, username="ubuntu", key_filename=dados["pem_path"], timeout=SSH_CONNECT_TIMEOUT)
                        
                        pool = SSHTransportPool(ip, {"username": "ubuntu", "key_filename": dados["pem_path"], "timeout": SSH_CONNECT_TIMEOUT})
                        pool._transports.append({"client": client, "transport": client.get_transport()})
                        
                        with GLOBAL["aracloud_lock"]:
                            GLOBAL["aracloud_contas"][nome] = {"pool": pool, "ip": ip, "client": client}
                            GLOBAL["aracloud_ips_ativos"].append(ip)
                            GLOBAL["aracloud_clients_ssh"][ip] = client
                        total_ips += 1
                        dizer(f"  ✅ IP {ip} ({nome}) conectado via SSH")
                        break # 1 IP por conta
                    except:
                        pass
            except: pass
        return total_ips

# --- DOWNLOAD DE EMAILS (PARQUETS) ---
def baixar_emails_provedores(provedores):
    dizer(f"📥 A baixar emails para {len(provedores)} provedores...")
    os.makedirs(DIR_EMAILS, exist_ok=True)
    
    # Listar ficheiros
    api = HfApi(token=HF_TOKEN)
    files = api.list_repo_files(HF_TRADER_REPO, repo_type="dataset")
    
    # Download Snapshot
    try:
        snapshot_download(repo_id=HF_TRADER_REPO, repo_type="dataset", token=HF_TOKEN, 
                          allow_patterns=["Trader_Emails/**/*.parquet"], local_dir="/content/repo_cache",
                          max_workers=16)
    except: pass

    for prov in provedores:
        path_txt = os.path.join(DIR_EMAILS, prov + ".txt")
        if os.path.exists(path_txt) and os.path.getsize(path_txt) > 0:
            continue # Já existe
            
        dizer(f"  Processando {prov}...")
        parquets = [f for f in files if f.startswith(f"Trader_Emails/{prov}/") and f.endswith(".parquet")]
        
        emails = set()
        for pq_file in parquets:
            local_pq = os.path.join("/content/repo_cache", pq_file)
            if not os.path.exists(local_pq): continue
            try:
                pf = pq.ParquetFile(local_pq)
                for batch in pf.iter_batches(columns=["email"]):
                    for val in batch.column(0).to_pylist():
                        if val and "@" in str(val):
                            emails.add(str(val).strip().lower())
            except: pass
        
        if emails:
            with open(path_txt, "w", encoding="utf-8") as f:
                f.write("\n".join(emails))
            dizer(f"    ✅ {prov}: {len(emails)} emails extraídos")

# --- LÓGICA DE VALIDAÇÃO SMTP ---
def validar_batch_emails(worker_ctx, provedor, mx_host, batch_emails):
    ip = worker_ctx["ip"]
    pool = worker_ctx["pool"]
    unknowns_found = 0
    
    # Resolver MX IP
    mx_ip = resolver_hostname_para_ip(mx_host)
    if not mx_ip: return 0
    
    chan = None
    try:
        chan = pool.acquire_channel(mx_ip, 25, timeout=15)
        if not chan: return 0
        
        # Banner
        banner = recv_smtp(chan, 10)
        if not banner or not banner[0].startswith("220"):
            return 0
            
        # EHLO
        chan.sendall(f"EHLO check.{provedor}\r\n".encode())
        ehlo_resp = recv_smtp(chan)
        if not ehlo_resp or not ehlo_resp[0].startswith("250"):
            return 0
            
        # STARTTLS (Opcional mas recomendado)
        if any("STARTTLS" in line.upper() for line in ehlo_resp):
            chan.sendall(b"STARTTLS\r\n")
            tls_resp = recv_smtp(chan)
            if tls_resp and tls_resp[0].startswith("220"):
                ctx = criar_contexto_tls()
                chan = ctx.wrap_socket(chan, server_hostname=mx_host)
                chan.sendall(f"EHLO check.{provedor}\r\n".encode())
                recv_smtp(chan)
        
        # MAIL FROM:<> (Null Sender - Obrigatório para RCPT TO, mas não envia email)
        chan.sendall(b"MAIL FROM:<>\r\n")
        mf_resp = recv_smtp(chan)
        if not mf_resp or not mf_resp[0].startswith("250"):
            # Alguns servidores rejeitam Null Sender, tentar dummy
            chan.sendall(b"MAIL FROM:<verify@check.local>\r\n")
            mf_resp = recv_smtp(chan)
            if not mf_resp or not mf_resp[0].startswith("250"):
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
                code = int(rr[0][:3]) if rr[0][:3].isdigit() else 0
                msg = " ".join(rr)
                status = classificar_resposta_smtp(code, msg)
                
                if status == "USER_UNKNOWN":
                    salvar_unknown(email, provedor)
                    unknowns_found += 1
                elif status == "ACEITE":
                    pass # Email válido, não fazemos nada
                elif status == "TEMPORARIO":
                    pass # Greylist/Temp, ignorar por agora
                else:
                    # Outros erros permanentes podem ser tratados aqui se desejado
                    pass
                    
            time.sleep(0.1) # Pequeno delay para não floodar
            
        # QUIT
        try:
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

def worker_loop_validacao(worker_ctx, provedores, mxs_map):
    worker_id = worker_ctx.get("worker_id", "W?")
    dizer(f"  🚀 Worker {worker_id} ({worker_ctx['ip']}) iniciado para validação.")
    
    # Rotação de provedores
    prov_queue = list(provedores)
    random.shuffle(prov_queue)
    
    while prov_queue and not GLOBAL.get("emergency_stop"):
        prov = prov_queue.pop(0)
        if prov not in mxs_map: continue
        
        path_txt = os.path.join(DIR_EMAILS, prov + ".txt")
        if not os.path.exists(path_txt): continue
        
        # Offset
        with GLOBAL["offsets_lock"]:
            offset = GLOBAL["offsets_por_provedor"].get(prov, 0)
            
        total_lines = sum(1 for _ in open(path_txt, "r", encoding="utf-8", errors="ignore"))
        if offset >= total_lines: continue # Terminado
        
        # Ler Batch
        batch_size = RCPT_LIMITS.get(prov, RCPT_DEFAULT)
        batch_size = min(batch_size, 100) # Limitar a 100 por conexão para validação ser mais rápida e segura
        
        emails_batch = []
        with open(path_txt, "r", encoding="utf-8", errors="ignore") as f:
            f.seek(0)
            # Pular offset
            for _ in range(offset): f.readline()
            
            # Ler batch
            for line in islice(f, batch_size * 2): # Ler mais para compensar unknowns já conhecidos
                email = line.strip().lower()
                if email and "@" in email and email not in GLOBAL["user_unknowns"]:
                    emails_batch.append(email)
                    if len(emails_batch) >= batch_size: break
        
        if not emails_batch:
            salvar_offset(prov, total_lines)
            continue
            
        # Validar
        mx_list = mxs_map[prov]
        mx_host = mx_list[0] # Usar o MX principal
        
        found = validar_batch_emails(worker_ctx, prov, mx_host, emails_batch)
        
        # Atualizar Offset
        novo_offset = offset + len(emails_batch)
        salvar_offset(prov, novo_offset)
        
        if found > 0:
            dizer(f"  🔍 {worker_id} [{prov}]: +{found} Unknowns (Total: {len(GLOBAL['user_unknowns'])})")
            
        # Re-enfileirar se não acabou
        if novo_offset < total_lines:
            prov_queue.append(prov)
            
        time.sleep(1) # Pausa entre batches

# --- MAIN ---
def main():
    global LOG_FILE, DEBUG_LOG
    
    execution_id = reset_global_state()
    os.makedirs(LOG_DIR, exist_ok=True)
    LOG_FILE = os.path.join(LOG_DIR, f"val_{execution_id}.log")
    DEBUG_LOG = os.path.join(LOG_DIR, f"debug_{execution_id}.log")
    
    dizer("="*60)
    dizer("VERISCOPE VALIDATOR - USER UNKNOWN HUNTER")
    dizer("="*60)
    
    # 1. Carregar Unknowns existentes (para não re-testar)
    carregar_unknowns_existentes()
    carregar_offsets()
    
    # 2. Inicializar Aracloud (SSH)
    mgr = AracloudManager()
    total_ips = mgr.inicializar()
    if total_ips == 0:
        dizer("❌ ERRO: Nenhum IP Aracloud disponível.")
        return
        
    # 3. Preparar Workers
    workers = []
    with GLOBAL["aracloud_lock"]:
        for i, (nome, estado) in enumerate(GLOBAL["aracloud_contas"].items()):
            workers.append({
                "worker_id": f"W{i+1:02d}",
                "ip": estado["ip"],
                "pool": estado["pool"],
                "conta": nome
            })
    GLOBAL["workers"] = workers
    
    # 4. Resolver MX e Baixar Emails
    dizer("🌐 A resolver MX dos 66 provedores...")
    mxs_map = {}
    for prov in PROVEDORES_66_TESTADOS:
        try:
            ans = dns.resolver.resolve(prov, 'MX')
            mxs = sorted([(r.preference, str(r.exchange).rstrip('.')) for r in ans])
            if mxs: mxs_map[prov] = [m[1] for m in mxs]
        except: pass
    dizer(f"  ✅ {len(mxs_map)} provedores com MX resolvido.")
    
    dizer("📥 A baixar/verificar emails (Parquets)...")
    baixar_emails_provedores(list(mxs_map.keys()))
    
    # 5. Iniciar Validação
    dizer("🚀 INICIANDO VALIDAÇÃO SMTP (Sem envio de DATA)...")
    threads = []
    for w in workers:
        t = threading.Thread(target=worker_loop_validacao, args=(w, list(mxs_map.keys()), mxs_map))
        threads.append(t)
        t.start()
        
    # Monitor
    try:
        while any(t.is_alive() for t in threads):
            time.sleep(10)
            dizer(f"  📊 Status: {len(GLOBAL['user_unknowns'])} Unknowns | {GLOBAL['emails_checked_count']} Verificados")
            
            # Upload periódico
            if GLOBAL["emails_checked_count"] % 5000 == 0 and GLOBAL["emails_checked_count"] > 0:
                upload_unknowns_hf()
                
    except KeyboardInterrupt:
        GLOBAL["emergency_stop"] = True
        
    # Final
    dizer("🏁 VALIDAÇÃO CONCLUÍDA.")
    upload_unknowns_hf()
    dizer(f"  ✅ Total de USER_UNKNOWN encontrados: {len(GLOBAL['user_unknowns'])}")
    dizer(f"  📄 Ficheiro: {UNKNOWN_FILE_LOCAL}")

if __name__ == "__main__":
    main()
