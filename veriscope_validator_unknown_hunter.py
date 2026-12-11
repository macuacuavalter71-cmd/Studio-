# -*- coding: utf-8 -*-
"""
VERISCOPE VALIDATOR - USER_UNKNOWN HUNTER V23.12-LITE (FIX AUTH)
OBJETIVO ÚNICO: Identificar emails inválidos (USER_UNKNOWN) via SMTP Verification.
NÃO ENVIA EMAILS. NÃO ATUALIZA DNS. NÃO USA TOKENS deSEC. NÃO BAIXA CHECKPOINTS.
ARQUITETURA: IPs Primários Aracloud | SSH Pool | Respeito RCPT_LIMITS
SAÍDA: user_unknowns_acumulado.csv (Local + HF)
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

HF_TOKEN = os.environ.get("HF_TOKEN", "").strip()
os.environ["HF_HUB_DISABLE_PROGRESS_BARS"] = "1"
os.environ["HF_DATASETS_DISABLE_PROGRESS_BARS"] = "1"
os.environ["TQDM_DISABLE"] = "1"
os.environ["HF_HUB_DISABLE_TELEMETRY"] = "1"
os.environ["HF_HUB_DISABLE_XET"] = "1"
os.environ["HF_HUB_DISABLE_IMPLICIT_TOKEN"] = "1"
os.environ["HF_HUB_ETAG_TIMEOUT"] = "60"
os.environ["HF_HUB_DOWNLOAD_TIMEOUT"] = "120"
os.environ["PYTHONUNBUFFERED"] = "1"

import subprocess

def install_packages():
    pkg_import_map = {
        "requests": "requests", "dnspython": "dns",
        "cryptography": "cryptography", "pandas": "pandas", "pyarrow": "pyarrow",
        "huggingface_hub": "huggingface_hub", "psutil": "psutil", "pysocks": "socks",
        "paramiko": "paramiko",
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

import threading, resource, re, gc, csv
import concurrent.futures, traceback, glob, shutil, random
from datetime import datetime, timezone
from collections import defaultdict, deque
from itertools import islice

import requests, dns.resolver, psutil
import pyarrow.parquet as pq
from huggingface_hub import HfApi, hf_hub_download, snapshot_download

try:
    import socks
except ImportError:
    subprocess.check_call([sys.executable, "-m", "pip", "install", "-q", "pysocks"])
    import socks

try:
    import paramiko
except ImportError:
    paramiko = None

threading.stack_size(256 * 1024)

try:
    _soft, _hard = resource.getrlimit(resource.RLIMIT_NOFILE)
    resource.setrlimit(resource.RLIMIT_NOFILE, (min(65536, _hard), _hard))
except Exception:
    pass

# --- DETECÇÃO DE AMBIENTE ---
if os.path.exists("/content") and os.access("/content", os.W_OK):
    BASE_DIR = "/content"
    print("[AMBIENTE] Google Colab detectado.")
else:
    BASE_DIR = os.getcwd()
    print(f"[AMBIENTE] GitHub Actions / Local detectado. Base: {BASE_DIR}")

# --- CONSTANTES ---
STOP_FILE = "/tmp/veriscope_stop"
MAX_EXECUTION_SECONDS = 5 * 3600 + 40 * 60

GLOBAL_CONNECTION_SEMAPHORE = threading.Semaphore(300)
GLOBAL_HF_SEMAPHORE = threading.Semaphore(16)
GLOBAL_FILEWRITE_SEMAPHORE = threading.Semaphore(32)
UNKNOWN_FILE_LOCK = threading.Lock()
GLOBAL_IP_REG_LOCK = threading.Lock()

HF_LOGS_REPO = "Valter3B/Campaign_Logs"
HF_TRADER_REPO = "Valter3B/Trader_Emails"
HF_ARACLOUD_REPO = "Valter3B/aracloud-servers"

WORKERS_DOWNLOAD = 16000
WORKERS_MX = 32000
SNAPSHOT_MAX_WORKERS = 16000
APAGAR_PARQUETS_APOS_USO = True
USAR_SNAPSHOT_PRIMEIRO = True

SMTP_TIMEOUT = 15
SMTP_TIMEOUT_ASIATICO = 30
SMTP_RECV_TIMEOUT = 30
SSH_CONNECT_TIMEOUT = 15
SSH_TUNNEL_TIMEOUT = 15

ARACLOUD_AUTH_URL = "https://vhi.servermania.com:5000/v3"
MAX_IPS_POR_CONTA = 1
MAX_IPS_UNICOS_POR_DIA = 250

# TIMEOUT MÁXIMO PARA AGUARDAR IPs (não entra em loop infinito)
MAX_WAIT_IPS_SECONDS = 600
IP_WAIT_POLL_INTERVAL = 20
MAX_AUTH_RETRIES = 3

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

BASE_LOCAL = os.path.join(BASE_DIR, "campaign_validator")
DIR_EMAILS = os.path.join(BASE_DIR, "emails_db")
DIR_ARACLOUD = os.path.join(BASE_DIR, "aracloud")
LOG_DIR = os.path.join(BASE_LOCAL, "logs")
DIR_REPO = os.path.join(BASE_DIR, "trader_repo")

UNKNOWN_FILE_LOCAL = os.path.join(BASE_LOCAL, "user_unknowns_acumulado.csv")
LOG_FILE = os.path.join(LOG_DIR, "validator.log")
DEBUG_LOG = os.path.join(LOG_DIR, "debug.log")
SMTP_RAW_LOG = os.path.join(LOG_DIR, "smtp_raw.txt")
CP_OFFSETS = os.path.join(BASE_LOCAL, "cp_offsets_validator.json")

# --- ESTADO GLOBAL ---
GLOBAL = {}
ARACLOUD_MGR_SINGLETON = None

def reset_global_state():
    global GLOBAL
    execution_id = "val_" + str(int(time.time())) + "_" + str(random.randint(1000, 9999))
    GLOBAL.clear()
    GLOBAL.update({
        "exec_id": execution_id, "monitor_running": True, "start_time": time.time(),
        "emergency_stop": False, "status": "NEW",
        "user_unknowns": set(), "user_unknowns_lock": threading.Lock(),
        "unknowns_found_count": 0, "emails_checked_count": 0,
        "aracloud_contas": {}, "aracloud_lock": threading.Lock(),
        "aracloud_ips_ativos": [], "aracloud_ips_usados_hoje": set(),
        "aracloud_data_reset": None, "aracloud_clients_ssh": {},
        "offsets_por_provedor": {}, "offsets_lock": threading.Lock(),
        "pq_total": 0, "pq_downloaded": 0, "pq_falhados": 0,
        "prov_total": 0, "prov_processed": 0, "emails_read": 0, "mx_found": 0,
        "snapshot_ok": False, "repo_files_cache": None,
        "provedor_cooldown": {}, "cooldown_lock": threading.Lock(),
        "vps_quarantine": {}, "vps_quarantine_lock": threading.Lock(),
        "smtp_tail": deque(maxlen=8),
        "smtp_respostas_provedores": deque(maxlen=15),
        "log_buffer": deque(maxlen=12),
        "workers": [], "workers_lock": threading.Lock(), "workers_ativos": 0,
        "orcamento_por_ip": {}, "orcamento_lock": threading.Lock(),
        "stats_lock": threading.Lock(),
    })
    return execution_id

# --- LOGS ---
def dizer(msg, save=True):
    ts = datetime.now().strftime("%H:%M:%S")
    line = "[" + ts + "] " + str(msg)
    try:
        GLOBAL["log_buffer"].append(line)
    except Exception:
        pass
    print(line, flush=True)
    if save and LOG_FILE and os.path.exists(os.path.dirname(LOG_FILE)):
        try:
            with GLOBAL_FILEWRITE_SEMAPHORE:
                with open(LOG_FILE, "a", encoding="utf-8") as f:
                    f.write(line + "\n")
        except Exception:
            pass

def debug_log(msg):
    if not DEBUG_LOG or not os.path.exists(os.path.dirname(DEBUG_LOG)):
        return
    ts = datetime.now().strftime("%H:%M:%S.%f")[:-3]
    try:
        with GLOBAL_FILEWRITE_SEMAPHORE:
            with open(DEBUG_LOG, "a", encoding="utf-8") as f:
                f.write("[" + ts + "] " + str(msg) + "\n")
    except Exception:
        pass

def smtp_log_raw(worker_id, ip, provedor, msg):
    try:
        if not os.path.exists(LOG_DIR):
            os.makedirs(LOG_DIR, exist_ok=True)
        ts = datetime.now().strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]
        linha = "[" + ts + "] [" + str(worker_id or "---") + "] [" + str(ip or "---") + "] [" + str(provedor or "---") + "] " + str(msg)
        with GLOBAL_FILEWRITE_SEMAPHORE:
            with open(SMTP_RAW_LOG, "a", encoding="utf-8") as f:
                f.write(linha + "\n")
        if GLOBAL and "smtp_tail" in GLOBAL:
            GLOBAL["smtp_tail"].append("[" + str(worker_id or "---") + "/" + str(ip or "---") + "] " + str(msg)[:60])
    except Exception as e:
        debug_log("smtp_log_raw: " + str(e))

# --- OFFSET MANAGER ---
def salvar_offset(provedor, offset):
    with GLOBAL["offsets_lock"]:
        GLOBAL["offsets_por_provedor"][provedor] = offset
    try:
        with GLOBAL_FILEWRITE_SEMAPHORE:
            with open(CP_OFFSETS, "w") as f:
                json.dump(GLOBAL["offsets_por_provedor"], f)
    except Exception:
        pass

def carregar_offsets():
    if os.path.exists(CP_OFFSETS):
        try:
            with open(CP_OFFSETS, "r") as f:
                data = json.load(f)
                with GLOBAL["offsets_lock"]:
                    GLOBAL["offsets_por_provedor"].update(data)
            dizer(f"  Offsets carregados para {len(data)} provedores")
        except Exception:
            pass

# --- USER UNKNOWN MANAGER ---
def carregar_unknowns_existentes():
    dizer("A carregar blacklist de USER_UNKNOWN existente...")
    unknowns = set()
    if os.path.exists(UNKNOWN_FILE_LOCAL):
        try:
            with open(UNKNOWN_FILE_LOCAL, "r", encoding="utf-8", errors="ignore") as f:
                reader = csv.DictReader(f)
                for row in reader:
                    if row and "email" in row and row["email"]:
                        unknowns.add(row["email"].lower().strip())
            dizer("  USER_UNKNOWNs carregados do disco local: " + "{:,}".format(len(unknowns)))
        except Exception as e:
            dizer("  AVISO: Erro ao ler ficheiro local: " + str(e)[:100])
    
    try:
        local = hf_hub_download(repo_id=HF_LOGS_REPO, filename="blacklists/user_unknowns_acumulado.csv",
                                repo_type="dataset", token=HF_TOKEN, force_download=True)
        if local and os.path.exists(local):
            os.makedirs(os.path.dirname(UNKNOWN_FILE_LOCAL) or ".", exist_ok=True)
            shutil.copy(local, UNKNOWN_FILE_LOCAL)
            with open(UNKNOWN_FILE_LOCAL, "r", encoding="utf-8", errors="ignore") as f:
                reader = csv.DictReader(f)
                for row in reader:
                    if row and "email" in row and row["email"]:
                        unknowns.add(row["email"].lower().strip())
            dizer("  ✅ Blacklist descarregada do HuggingFace")
    except Exception as e:
        dizer("  ℹ️ Ficheiro user_unknowns ainda não existe no HF (normal na 1ª execução): " + str(e)[:100])
    
    with GLOBAL["user_unknowns_lock"]:
        GLOBAL["user_unknowns"].update(unknowns)
    dizer("  USER_UNKNOWNs activos na blacklist: " + "{:,}".format(len(GLOBAL["user_unknowns"])))

def salvar_unknown(email, provedor):
    try:
        email = email.lower().strip()
    except Exception:
        return
    if not email or "@" not in email:
        return
    with GLOBAL["user_unknowns_lock"]:
        if email in GLOBAL["user_unknowns"]:
            return
        GLOBAL["user_unknowns"].add(email)
        GLOBAL["unknowns_found_count"] += 1
    try:
        with UNKNOWN_FILE_LOCK:
            os.makedirs(os.path.dirname(UNKNOWN_FILE_LOCAL) or ".", exist_ok=True)
            file_exists = os.path.exists(UNKNOWN_FILE_LOCAL) and os.path.getsize(UNKNOWN_FILE_LOCAL) > 0
            with open(UNKNOWN_FILE_LOCAL, "a", encoding="utf-8", newline="") as f:
                writer = csv.writer(f)
                if not file_exists:
                    writer.writerow(["email", "provedor", "primeiro_visto", "vezes_rejeitado"])
                writer.writerow([email, provedor, datetime.now().isoformat(), 1])
    except Exception as e:
        debug_log("salvar_unknown: " + str(e))

def upload_unknowns_hf():
    if not os.path.exists(UNKNOWN_FILE_LOCAL):
        return
    try:
        api = HfApi(token=HF_TOKEN)
        api.upload_file(path_or_fileobj=UNKNOWN_FILE_LOCAL,
                        path_in_repo="blacklists/user_unknowns_acumulado.csv",
                        repo_id=HF_LOGS_REPO, repo_type="dataset", token=HF_TOKEN)
        with GLOBAL["user_unknowns_lock"]:
            uk_n = len(GLOBAL["user_unknowns"])
        dizer("  📤 USER_UNKNOWNs enviados para HuggingFace (" + "{:,}".format(uk_n) + ")")
    except Exception as e:
        dizer("  AVISO: upload de blacklist falhou (" + str(e)[:100] + ")")

# --- REDE E SMTP ---
_HOSTNAME_IP_CACHE = {}
_HOSTNAME_IP_CACHE_LOCK = threading.Lock()
_HOSTNAME_CACHE_TTL = 300

def resolver_hostname_para_ip(hostname):
    if not hostname:
        return None
    try:
        ipaddress.ip_address(hostname)
        return hostname
    except ValueError:
        pass
    with _HOSTNAME_IP_CACHE_LOCK:
        entry = _HOSTNAME_IP_CACHE.get(hostname)
        if entry:
            ip, ts = entry
            if time.time() - ts < _HOSTNAME_CACHE_TTL:
                return ip
    try:
        ip = socket.gethostbyname(hostname)
        with _HOSTNAME_IP_CACHE_LOCK:
            _HOSTNAME_IP_CACHE[hostname] = (ip, time.time())
        return ip
    except socket.gaierror:
        try:
            answers = dns.resolver.resolve(hostname, 'A')
            if answers:
                ip = str(answers[0])
                with _HOSTNAME_IP_CACHE_LOCK:
                    _HOSTNAME_IP_CACHE[hostname] = (ip, time.time())
                return ip
        except Exception:
            pass
    return None

def get_timeout(provedor):
    if provedor in PROVEDORES_ASIATICOS:
        return SMTP_TIMEOUT_ASIATICO
    return SMTP_TIMEOUT

def recv_smtp(sock, timeout=None):
    if timeout is None:
        timeout = SMTP_RECV_TIMEOUT
    deadline = time.time() + timeout
    buf = b""
    lines = []
    while True:
        restante = deadline - time.time()
        if restante <= 0:
            break
        try:
            sock.settimeout(max(0.5, restante))
            data = sock.recv(131072)
        except socket.timeout:
            break
        except Exception:
            break
        if not data:
            break
        buf += data
        while b"\r\n" in buf:
            ln, buf = buf.split(b"\r\n", 1)
            s = ln.decode(errors="ignore")
            lines.append(s)
        if lines:
            m = re.match(r"^(\d{3})([- ]?)(.*)$", lines[-1])
            if m and m.group(2) != "-":
                break
        if len(buf) > 8 * 1024 * 1024:
            break
    if buf.strip():
        lines.append(buf.decode(errors="ignore").strip())
    return lines

def classificar_resposta_smtp(smtp_code, smtp_message, provedor):
    code = int(smtp_code) if smtp_code else 0
    msg_low = str(smtp_message or "").lower()
    
    if 200 <= code < 300:
        return "ACEITE", "SMTP acceptance"
    if code == 421:
        return "CONEXAO_FECHADA", "421 connection closed"
    if code == 450:
        return "MAILBOX_BUSY", "450 mailbox busy"
    if code == 451:
        if "greylist" in msg_low:
            return "GREYLIST", "451 greylist"
        return "TEMPORARIA", "451 falha temporaria"
    if code == 452:
        return "TOO_MANY", "452 too many recipients"
    if 400 <= code < 500:
        return "TEMPORARIA", "Falha temporaria"
    if code == 530 and "starttls" in msg_low:
        return "TLS_OBRIGATORIO", "530 STARTTLS obrigatorio"
    if code == 550:
        return "USER_UNKNOWN", "550 user unknown"
    if code == 552:
        return "QUOTA_EXCEEDED", "552 quota exceeded"
    if code == 553:
        return "INVALID_DOMAIN", "553 invalid domain"
    if code == 554:
        return "BLACKLIST", "554 blocked/blacklist"
    if 500 <= code < 600:
        if "starttls" in msg_low:
            return "TLS_OBRIGATORIO", "STARTTLS obrigatorio"
        if any(kw in msg_low for kw in ["user unknown", "no such user", "does not exist",
                                         "invalid recipient", "mailbox not found",
                                         "unknown user", "recipient rejected", "account not found"]):
            return "USER_UNKNOWN", "Destinatario inexistente"
        return "PERMANENTE", "Rejeicao permanente generica"
    return "DESCONHECIDA", "Codigo " + str(code)

def criar_contexto_tls():
    ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    ctx.check_hostname = False
    ctx.verify_mode = ssl.CERT_NONE
    try:
        ctx.set_ciphers("ECDHE+AESGCM:ECDHE+CHACHA20:DHE+AESGCM:DHE+CHACHA20:AES128-GCM-SHA256:AES256-GCM-SHA384:AES128-SHA256:AES256-SHA256:!aNULL:!eNULL:!MD5:!RC4:!DES:!3DES")
    except Exception:
        try:
            ctx.set_ciphers("DEFAULT:@SECLEVEL=1")
        except Exception:
            pass
    try:
        ctx.minimum_version = ssl.TLSVersion.TLSv1_2
        ctx.maximum_version = ssl.TLSVersion.TLSv1_3
    except Exception:
        pass
    return ctx

def ip_publico_valido(ip):
    if not ip:
        return False
    ip_str = str(ip).strip()
    if not re.match(r'^[\d.]+$', ip_str):
        return False
    try:
        partes = [int(p) for p in ip_str.split(".")]
    except Exception:
        return False
    if len(partes) != 4:
        return False
    for p in partes:
        if p < 0 or p > 255:
            return False
    a, b = partes[0], partes[1]
    if a in (0, 10, 127, 255):
        return False
    if a == 172 and 16 <= b <= 31:
        return False
    if a == 192 and b == 168:
        return False
    if a == 169 and b == 254:
        return False
    if a >= 224:
        return False
    if a == 100 and 64 <= b <= 127:
        return False
    if a == 198 and b in (18, 19):
        return False
    return True

# --- SSL CHANNEL WRAPPER (para TLS em canais paramiko) ---
class SSLChannelWrapper:
    def __init__(self, channel, server_hostname, handshake_timeout=20):
        self._channel = channel
        ctx = criar_contexto_tls()
        self._incoming = ssl.MemoryBIO()
        self._outgoing = ssl.MemoryBIO()
        self._sslobj = ctx.wrap_bio(self._incoming, self._outgoing, server_hostname=server_hostname)
        self._handshake_timeout = handshake_timeout
        self._fazer_handshake()

    def _escoar_saida(self):
        while True:
            data = self._outgoing.read()
            if not data:
                break
            try:
                self._channel.sendall(data)
            except (OSError, EOFError):
                return

    def _alimentar_entrada(self, timeout):
        if timeout is None or timeout <= 0:
            timeout = 10
        self._channel.settimeout(timeout)
        try:
            data = self._channel.recv(65536)
        except socket.timeout:
            raise
        if not data:
            self._incoming.write_eof()
            return False
        self._incoming.write(data)
        return True

    def _fazer_handshake(self):
        fim = time.time() + self._handshake_timeout
        while True:
            try:
                self._sslobj.do_handshake()
                self._escoar_saida()
                return
            except ssl.SSLWantReadError:
                self._escoar_saida()
                restante = max(1.0, fim - time.time())
                if time.time() >= fim:
                    raise socket.timeout("TLS handshake timeout")
                self._alimentar_entrada(restante)
            except ssl.SSLWantWriteError:
                self._escoar_saida()
            except ssl.SSLError:
                try:
                    self._channel.close()
                except Exception:
                    pass
                raise

    def sendall(self, data):
        view = memoryview(data) if not isinstance(data, memoryview) else data
        total = len(view)
        enviado = 0
        while enviado < total:
            try:
                written = self._sslobj.write(view[enviado:])
                enviado += written
                self._escoar_saida()
            except ssl.SSLWantWriteError:
                self._escoar_saida()

    def recv(self, n=65536):
        while True:
            try:
                out = self._sslobj.read(n)
                self._escoar_saida()
                return out
            except ssl.SSLWantReadError:
                self._escoar_saida()
                restante = self._channel.gettimeout() or 10
                if not self._alimentar_entrada(restante):
                    return b""
            except ssl.SSLWantWriteError:
                self._escoar_saida()

    def settimeout(self, t):
        try:
            self._channel.settimeout(t)
        except Exception:
            pass

    def gettimeout(self):
        try:
            return self._channel.gettimeout()
        except Exception:
            return None

    def close(self):
        try:
            self._sslobj.unwrap()
        except Exception:
            pass
        try:
            self._channel.close()
        except Exception:
            pass

# --- SSH TRANSPORT POOL (ORIGINAL COMPLETO) ---
class SSHTransportPool:
    def __init__(self, relay_ip, ssh_connect_kwargs, max_channels_per_transport=20, max_transports=4, max_channels_per_destination=3):
        self.relay_ip = relay_ip
        self.ssh_connect_kwargs = ssh_connect_kwargs
        self.max_channels_per_transport = max_channels_per_transport
        self.max_transports = max_transports
        self.max_channels_per_destination = max_channels_per_destination
        self._transports = []
        self._condition = threading.Condition(threading.RLock())
        self._channel_leases = {}
        self._destination_semaphores = {}
        self._destination_lock = threading.Lock()
        self._ulimit_checked = False

    def _create_new_transport(self):
        try:
            client = paramiko.SSHClient()
            client.set_missing_host_key_policy(paramiko.AutoAddPolicy())
            client.connect(hostname=self.relay_ip, **self.ssh_connect_kwargs)
            transport = client.get_transport()
            if transport is None:
                return None
            transport.set_keepalive(15)
            if not self._ulimit_checked:
                self._ulimit_checked = True
                try:
                    stdin, stdout, stderr = client.exec_command("ulimit -n 65535 2>/dev/null; ulimit -n", timeout=10)
                    stdout.read()
                except Exception:
                    pass
            return {
                "client": client,
                "transport": transport,
                "semaphore": threading.BoundedSemaphore(self.max_channels_per_transport),
                "active_channels": 0
            }
        except Exception as e:
            debug_log("[SSH POOL] Falha ao criar novo transporte para " + str(self.relay_ip) + ": " + str(e))
            return None

    def _get_destination_semaphore(self, dest_ip):
        sem = self._destination_semaphores.get(dest_ip)
        if sem is None:
            with self._destination_lock:
                sem = self._destination_semaphores.get(dest_ip)
                if sem is None:
                    sem = threading.BoundedSemaphore(self.max_channels_per_destination)
                    self._destination_semaphores[dest_ip] = sem
        return sem

    def acquire_channel(self, dest_ip, dest_port, timeout=15):
        destination_sem = self._get_destination_semaphore(dest_ip)
        max_retries = 2
        backoff_schedule = [1, 2]
        attempt = 0
        while True:
            slot = self._acquire_transport(timeout=10)
            if slot is None:
                return None
            got_dest = destination_sem.acquire(timeout=timeout)
            if not got_dest:
                self._release_transport(slot)
                return None
            channel = None
            try:
                transport = slot["transport"]
                if not transport.is_active():
                    raise paramiko.SSHException("Transport not active")
                channel = transport.open_channel(
                    kind="direct-tcpip",
                    dest_addr=(dest_ip, dest_port),
                    src_addr=("127.0.0.1", 0),
                    timeout=timeout
                )
                channel.settimeout(timeout)
                channel._vp_pool = self
                with self._condition:
                    self._channel_leases[id(channel)] = (slot, destination_sem)
                return channel
            except Exception as e:
                is_connect_failed = ("Connect failed" in str(e) or "Administratively prohibited" in str(e) or "Resource shortage" in str(e))
                debug_log("[SSH POOL] Falha ao abrir canal para " + str(dest_ip) + ":" + str(dest_port) + " (tent " + str(attempt+1) + "): " + str(e))
                if channel is not None:
                    try:
                        channel.close()
                    except:
                        pass
                destination_sem.release()
                self._release_transport(slot)
                if is_connect_failed and attempt < max_retries:
                    time.sleep(backoff_schedule[attempt])
                    attempt += 1
                    continue
                return None

    def release_channel(self, channel):
        if channel is None:
            return
        with self._condition:
            lease = self._channel_leases.pop(id(channel), None)
        try:
            channel.close()
        except Exception:
            pass
        finally:
            if lease:
                slot, dest_sem = lease
                dest_sem.release()
                self._release_transport(slot)

    def _acquire_transport(self, timeout):
        deadline = time.monotonic() + timeout
        while True:
            with self._condition:
                alive = []
                for slot in self._transports:
                    if slot["transport"] and slot["transport"].is_active():
                        alive.append(slot)
                    else:
                        if slot["active_channels"] == 0:
                            try:
                                slot["client"].close()
                            except:
                                pass
                self._transports = alive
                for slot in self._transports:
                    if slot["semaphore"].acquire(blocking=False):
                        slot["active_channels"] += 1
                        return slot
                if len(self._transports) < self.max_transports:
                    new_slot = self._create_new_transport()
                    if new_slot:
                        self._transports.append(new_slot)
                        new_slot["semaphore"].acquire(blocking=False)
                        new_slot["active_channels"] += 1
                        return new_slot
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    return None
                self._condition.wait(timeout=min(remaining, 0.5))

    def _release_transport(self, slot):
        with self._condition:
            slot["semaphore"].release()
            slot["active_channels"] = max(0, slot["active_channels"] - 1)
            self._condition.notify_all()

# --- ARACLOUD MANAGER (ORIGINAL COMPLETO COM AUTH ROBUSTA) ---
class AracloudManager:
    def __init__(self):
        self.auth_url = ARACLOUD_AUTH_URL
        self.tokens = {}
        self.compute_urls = {}
        self.network_urls = {}
        self.pub_nets_cache = {}

    def _carregar_credenciais_hf(self):
        os.makedirs(DIR_ARACLOUD, exist_ok=True)
        credenciais = {}
        try:
            api = HfApi(token=HF_TOKEN)
            fs = list(api.list_repo_files(repo_id=HF_ARACLOUD_REPO, repo_type="dataset"))
        except Exception as e:
            dizer("  AVISO: falha ao listar repo " + HF_ARACLOUD_REPO + ": " + str(e)[:120])
            return credenciais
        dizer("  Repo " + HF_ARACLOUD_REPO + ": " + str(len(fs)) + " ficheiros")
        pastas = sorted({f.split("/")[0] for f in fs if f.startswith("servidor-") and "/" in f})
        dizer("  Pastas de servidor: " + str(len(pastas)) + " -> " + ", ".join(pastas))
        for pasta in pastas:
            try:
                fcred = pasta + "/credenciais.json"
                fpem = pasta + "/k.pem"
                if fcred not in fs:
                    dizer("  AVISO: " + pasta + " sem credenciais.json")
                    continue
                fcontas = None
                for cand in (pasta + "/Contas.json", pasta + "/contas.json", pasta + "/conta.json"):
                    if cand in fs:
                        fcontas = cand
                        break
                local_cred = hf_hub_download(repo_id=HF_ARACLOUD_REPO, filename=fcred, repo_type="dataset", token=HF_TOKEN, force_download=True)
                with open(local_cred, "r", encoding="utf-8") as f:
                    dados = json.load(f)
                if "api" not in dados:
                    dados["api"] = {}
                if fcontas:
                    local_contas = hf_hub_download(repo_id=HF_ARACLOUD_REPO, filename=fcontas, repo_type="dataset", token=HF_TOKEN, force_download=True)
                    with open(local_contas, "r", encoding="utf-8") as f:
                        cd = json.load(f)
                    for k in ("domain_id", "project_id", "identity_url"):
                        if k in cd:
                            dados["api"][k] = cd[k]
                    if "api_users" in cd:
                        dados["api"]["api_users"] = cd["api_users"]
                    dizer("  ✅ " + pasta + ": " + fcontas.split("/")[-1] + " OK (domain=" + str(cd.get("domain_id", "?"))[:12] + "...)")
                else:
                    dizer("  ⚠️ " + pasta + ": sem Contas.json - auth descobrirá o projeto")
                pem_path = ""
                if fpem in fs:
                    pem_path = hf_hub_download(repo_id=HF_ARACLOUD_REPO, filename=fpem, repo_type="dataset", token=HF_TOKEN, force_download=True)
                    try:
                        os.chmod(pem_path, 0o600)
                    except Exception:
                        pass
                else:
                    dizer("  ⚠️ " + pasta + ": sem k.pem")
                credenciais[pasta] = {"cred": dados, "pem_path": pem_path}
            except Exception as e:
                dizer("  ⚠️ ERRO em " + pasta + ": " + str(e)[:120])
                debug_log("aracloud cred " + pasta + ": " + traceback.format_exc())
        return credenciais

    def _autenticar(self, nome_conta, cred):
        api = cred.get("api", {})
        user = api.get("utilizador") or api.get("user", "")
        password = api.get("password") or api.get("pass", "")
        domain_id = api.get("domain_id", "default")
        project_id = api.get("project_id", "")
        auth_url = (api.get("identity_url") or self.auth_url).rstrip("/")
        if not user or not password:
            dizer("  AVISO: " + nome_conta + " sem utilizador/password")
            return None
        identity = {"methods": ["password"], "password": {"user": {"name": user, "domain": {"id": domain_id}, "password": password}}}
        try:
            token = None
            catalog = []
            # Tentativa 1: scoped com project_id
            if project_id:
                r = requests.post(auth_url + "/auth/tokens",
                                  json={"auth": {"identity": identity, "scope": {"project": {"id": project_id}}}},
                                  timeout=30, verify=False)
                if r.status_code in (200, 201):
                    token = r.headers.get("X-Subject-Token")
                    try:
                        catalog = r.json().get("token", {}).get("catalog", [])
                    except Exception:
                        pass
            # Tentativa 2: unscoped -> descobrir projetos -> scoped
            if not token:
                r1 = requests.post(auth_url + "/auth/tokens", json={"auth": {"identity": identity}}, timeout=30, verify=False)
                if r1.status_code not in (200, 201):
                    debug_log("aracloud auth unscoped " + nome_conta + ": HTTP " + str(r1.status_code) + " " + r1.text[:200])
                    return None
                t1 = r1.headers.get("X-Subject-Token")
                projects = []
                try:
                    rp = requests.get(auth_url + "/auth/projects", headers={"X-Auth-Token": t1}, timeout=30, verify=False)
                    if rp.status_code == 200:
                        projects = rp.json().get("projects", [])
                except Exception:
                    pass
                if not projects:
                    debug_log("aracloud auth " + nome_conta + ": sem projetos")
                    return None
                pid = project_id or projects[0].get("id")
                r2 = requests.post(auth_url + "/auth/tokens",
                                   json={"auth": {"identity": identity, "scope": {"project": {"id": pid}}}},
                                   timeout=30, verify=False)
                if r2.status_code not in (200, 201):
                    debug_log("aracloud auth scoped2 " + nome_conta + ": HTTP " + str(r2.status_code))
                    return None
                token = r2.headers.get("X-Subject-Token")
                try:
                    catalog = r2.json().get("token", {}).get("catalog", [])
                except Exception:
                    pass
            if token:
                self.tokens[nome_conta] = token
                cu = nu = None
                for service in catalog:
                    if service.get("type") == "compute":
                        for ep in service.get("endpoints", []):
                            if ep.get("interface") == "public":
                                cu = ep.get("url", "").rstrip("/")
                                break
                    if service.get("type") == "network":
                        for ep in service.get("endpoints", []):
                            if ep.get("interface") == "public":
                                nu = ep.get("url", "").rstrip("/")
                                break
                if cu:
                    self.compute_urls[nome_conta] = cu
                    dizer("  ✅ " + nome_conta + ": compute_url = " + cu[:60])
                else:
                    dizer("  ⚠️ " + nome_conta + ": sem endpoint compute")
                if nu:
                    self.network_urls[nome_conta] = nu
                return token
        except Exception as e:
            debug_log("aracloud auth " + nome_conta + ": " + str(e)[:160])
        return None

    def _listar_servidor(self, nome_conta, cred):
        token = self.tokens.get(nome_conta)
        compute_url = self.compute_urls.get(nome_conta)
        if not token or not compute_url:
            return None
        hostname = cred.get("hostname", "") or cred.get("name", "") or cred.get("api", {}).get("name", "")
        try:
            r = requests.get(compute_url + "/servers/detail", headers={"X-Auth-Token": token}, timeout=30, verify=False)
            if r.status_code == 200:
                servers = r.json().get("servers", [])
                for s in servers:
                    if hostname and (s.get("name") == hostname or hostname in s.get("name", "")):
                        return s["id"]
                if servers:
                    return servers[0]["id"]
        except Exception as e:
            debug_log("aracloud listar " + nome_conta + ": " + str(e)[:160])
        return None

    def _ips_publicos_servidor(self, nome_conta, server_id):
        token = self.tokens.get(nome_conta)
        compute_url = self.compute_urls.get(nome_conta)
        if not token or not compute_url:
            return []
        try:
            r = requests.get(compute_url + "/servers/" + str(server_id), headers={"X-Auth-Token": token}, timeout=30, verify=False)
            if r.status_code == 200:
                sv = r.json().get("server", {})
                ips = [a["addr"] for lst in (sv.get("addresses") or {}).values() for a in lst if a.get("version") == 4]
                return [i for i in ips if ip_publico_valido(i)]
        except Exception as e:
            debug_log("aracloud ips_servidor " + nome_conta + ": " + str(e)[:160])
        return []

    def _abrir_ssh(self, nome_conta, ip, pem_path):
        if paramiko is None:
            debug_log("paramiko indisponivel - sem SSH")
            return None, None
        if not pem_path or not os.path.exists(pem_path):
            return None, None
        for usuario in ("ubuntu", "root"):
            try:
                client = paramiko.SSHClient()
                client.set_missing_host_key_policy(paramiko.AutoAddPolicy())
                try:
                    client.connect(hostname=ip, username=usuario, key_filename=pem_path,
                                   timeout=SSH_CONNECT_TIMEOUT, allow_agent=False, look_for_keys=False)
                except Exception:
                    pkey = paramiko.RSAKey.from_private_key_file(pem_path)
                    client.connect(hostname=ip, username=usuario, pkey=pkey,
                                   timeout=SSH_CONNECT_TIMEOUT, allow_agent=False, look_for_keys=False)
                return client, usuario
            except Exception as e:
                debug_log("aracloud ssh " + nome_conta + " " + ip + " (" + usuario + "): " + str(e)[:120])
        return None, None

    def _registar_ip(self, conta_estado, ip, item_id, tipo, ssh_client, tbl=None, conta_lock=None):
        if conta_lock:
            with conta_lock:
                _existing = {x.get("ip") for x in conta_estado.get("ips_ativos", []) if isinstance(x, dict)}
                if ip in _existing:
                    return
                conta_estado["ips_ativos"].append({"ip": ip, "id": item_id, "tipo": tipo, "tbl": tbl})
                if tipo != "primario":
                    conta_estado["total_ips_unicos"] = conta_estado.get("total_ips_unicos", 0) + 1
        else:
            _existing = {x.get("ip") for x in conta_estado.get("ips_ativos", []) if isinstance(x, dict)}
            if ip in _existing:
                return
            conta_estado["ips_ativos"].append({"ip": ip, "id": item_id, "tipo": tipo, "tbl": tbl})
            if tipo != "primario":
                conta_estado["total_ips_unicos"] = conta_estado.get("total_ips_unicos", 0) + 1
        with GLOBAL_IP_REG_LOCK:
            GLOBAL["aracloud_ips_usados_hoje"].add(ip)
        if ip not in GLOBAL["aracloud_ips_ativos"]:
            GLOBAL["aracloud_ips_ativos"].append(ip)
        if ssh_client is not None:
            GLOBAL["aracloud_clients_ssh"][ip] = ssh_client
        with GLOBAL["orcamento_lock"]:
            GLOBAL["orcamento_por_ip"].setdefault(ip, {})

    def _reset_diario_se_necessario(self):
        hoje = datetime.now(timezone.utc).strftime("%Y-%m-%d")
        if GLOBAL.get("aracloud_data_reset") != hoje:
            dizer("  Aracloud: novo dia UTC - a resetar IPs usados hoje")
            GLOBAL["aracloud_ips_usados_hoje"] = set()
            GLOBAL["aracloud_data_reset"] = hoje

    def inicializar(self):
        self._reset_diario_se_necessario()
        credenciais = self._carregar_credenciais_hf()
        dizer("  Aracloud: " + str(len(credenciais)) + " contas com credenciais")
        total_ips = 0
        contas_funcionais = 0
        max_workers_contas = min(12, len(credenciais) or 1)
        dizer("  🚀 A inicializar " + str(len(credenciais)) + " contas em paralelo (" + str(max_workers_contas) + " workers)...")
        with concurrent.futures.ThreadPoolExecutor(max_workers=max_workers_contas) as executor:
            future_to_conta = {
                executor.submit(self._inicializar_conta, nome_conta, dados): nome_conta
                for nome_conta, dados in credenciais.items()
            }
            for future in concurrent.futures.as_completed(future_to_conta):
                nome_conta = future_to_conta[future]
                try:
                    ips_conta, is_funcional = future.result()
                    if is_funcional:
                        contas_funcionais += 1
                    total_ips += ips_conta
                except Exception as e:
                    debug_log("Erro critico na conta " + nome_conta + ": " + traceback.format_exc())
                    dizer("  AVISO: Erro critico na conta " + nome_conta + ": " + str(e)[:100])
        dizer("  Aracloud: " + str(contas_funcionais) + " contas funcionais, " + str(total_ips) + " IPs activos (Primários)")
        return total_ips

    def _inicializar_conta(self, nome_conta, dados):
        if GLOBAL.get("emergency_stop"):
            return 0, False
        cred = dados["cred"]
        pem_path = dados["pem_path"]
        if not pem_path:
            dizer("  AVISO: " + nome_conta + " sem k.pem - saltado")
            return 0, False
        
        # Retry de autenticação com tentativas máximas
        token = None
        for tentativa in range(MAX_AUTH_RETRIES):
            token = self._autenticar(nome_conta, cred)
            if token:
                break
            if tentativa < MAX_AUTH_RETRIES - 1:
                time.sleep(5 * (tentativa + 1))
        
        if not token:
            dizer("  ⚠️ " + nome_conta + ": falha autenticação após " + str(MAX_AUTH_RETRIES) + " tentativas")
            return 0, False
        
        server_id = self._listar_servidor(nome_conta, cred)
        if not server_id:
            dizer("  AVISO: servidor nao encontrado em " + nome_conta)
            return 0, False
        with GLOBAL["aracloud_lock"]:
            conta_estado = dict(GLOBAL["aracloud_contas"].get(nome_conta, {}) or {})
            conta_estado["server_id"] = server_id
            conta_estado["pem_path"] = pem_path
            hoje = datetime.now(timezone.utc).strftime("%Y-%m-%d")
            if conta_estado.get("data") != hoje:
                conta_estado["total_ips_unicos"] = 0
                conta_estado["data"] = hoje
            conta_estado["ips_ativos"] = []
        ips_base = self._ips_publicos_servidor(nome_conta, server_id)
        primary_ip = None
        ssh_prim = None
        usuario = None
        for ipb in ips_base:
            cli, usr = self._abrir_ssh(nome_conta, ipb, pem_path)
            if cli is not None:
                primary_ip = ipb
                ssh_prim = cli
                usuario = usr
                break
        if not primary_ip:
            dizer("  AVISO: " + nome_conta + " sem IP publico acessivel por SSH - saltado")
            with GLOBAL["aracloud_lock"]:
                GLOBAL["aracloud_contas"][nome_conta] = conta_estado
            return 0, False
        pool = SSHTransportPool(
            relay_ip=primary_ip,
            ssh_connect_kwargs={
                "username": usuario, "key_filename": pem_path,
                "timeout": SSH_CONNECT_TIMEOUT, "allow_agent": False, "look_for_keys": False
            }
        )
        initial_transport = ssh_prim.get_transport()
        if initial_transport:
            initial_transport.set_keepalive(15)
            pool._transports.append({
                "client": ssh_prim,
                "transport": initial_transport,
                "semaphore": threading.BoundedSemaphore(pool.max_channels_per_transport),
                "active_channels": 0
            })
        conta_estado["transport_pool"] = pool
        conta_lock = threading.Lock()
        self._registar_ip(conta_estado, primary_ip, None, "primario", ssh_prim, None, conta_lock)
        smtp_ok = probe_smtp_outbound(pool)
        conta_estado["smtp_ok"] = smtp_ok
        if not smtp_ok:
            dizer("  🛑 " + nome_conta + " (" + primary_ip + "): SSH OK mas PORTA 25 DE SAIDA BLOQUEADA - VPS em quarentena")
            with GLOBAL["vps_quarantine_lock"]:
                GLOBAL["vps_quarantine"][primary_ip] = {"nome": nome_conta, "motivo": "porta 25 bloqueada"}
        if smtp_ok:
            dizer("  ✅ IP Primário " + primary_ip + " activo em " + nome_conta + " (SSH+SMTP OK)")
        with GLOBAL["aracloud_lock"]:
            GLOBAL["aracloud_contas"][nome_conta] = conta_estado
        return (1 if smtp_ok else 0), (smtp_ok and True)

    def obter_lista_workers(self):
        workers = []
        vistos = set()
        with GLOBAL["aracloud_lock"]:
            aracloud_items = list(GLOBAL.get("aracloud_contas", {}).items())
        i = 0
        for nome, estado in aracloud_items:
            prim = next((x["ip"] for x in estado.get("ips_ativos", []) if x.get("tipo") == "primario"), None)
            pool = estado.get("transport_pool")
            if not pool or not prim:
                continue
            if estado.get("smtp_ok", True) is False:
                continue
            if prim in vistos:
                continue
            vistos.add(prim)
            workers.append({
                "worker_id": "W" + str(i + 1).zfill(2),
                "ip": prim,
                "ssh_client": GLOBAL.get("aracloud_clients_ssh", {}).get(prim),
                "transport_pool": pool,
                "ip_primario": prim,
                "conta_nome": nome,
                "idx": i,
            })
            i += 1
        return workers

# --- PROBE SMTP OUTBOUND ---
PROBE_MXS = [
    ("mxs.mail.ru", 25),
    ("gmail-smtp-in.l.google.com", 25),
    ("mx1.mail.yahoo.co.jp", 25),
]

def probe_smtp_outbound(pool):
    for host, porta in PROBE_MXS:
        mx_ip = resolver_hostname_para_ip(host)
        if not mx_ip:
            continue
        canal = None
        try:
            canal = pool.acquire_channel(mx_ip, porta, timeout=10)
            if canal is None:
                continue
            banner = _ler_banner_com_deadline(canal, timeout_total=12)
            if banner and banner.startswith("220"):
                return True
        except Exception:
            pass
        finally:
            if canal is not None:
                try:
                    canal.close()
                except Exception:
                    pass
    return False

def fechar_canal(canal):
    if canal is None:
        return
    pool = getattr(canal, "_vp_pool", None)
    if pool is not None:
        pool.release_channel(canal)
        return
    try:
        canal.close()
    except Exception:
        pass

def _ler_banner_com_deadline(canal, timeout_total=20):
    buf = b""
    fim = time.time() + timeout_total
    while time.time() < fim:
        try:
            canal.settimeout(max(0.5, fim - time.time()))
            d = canal.recv(4096)
        except socket.timeout:
            if buf:
                break
            continue
        except Exception:
            break
        if not d:
            break
        buf += d
        lines = buf.split(b"\r\n")
        if len(lines) >= 2 and lines[-1] == b"":
            final_line = lines[-2].decode(errors="ignore")
            if len(final_line) >= 4 and final_line[:3].isdigit() and final_line[3] == ' ':
                break
    txt = buf.decode(errors="ignore").strip()
    return txt if txt else None

# --- CONEXÃO SMTP ---
def tentar_conexao_via_aracloud(worker_ctx, mx_host, timeout, provedor):
    ip = worker_ctx.get("ip") if worker_ctx else None
    pool = worker_ctx.get("transport_pool") if worker_ctx else None
    worker_id = worker_ctx.get("worker_id") if worker_ctx else "---"
    if not pool:
        smtp_log_raw(worker_id, ip, provedor, "🛑 sem transport_pool - nao e possivel ligar")
        return None, None, "sem_pool"
    mx_ip = resolver_hostname_para_ip(mx_host)
    if mx_ip is None:
        smtp_log_raw(worker_id, ip, provedor, "    DNS LOCAL FALHOU para " + mx_host)
        return None, None, "dns_local_fail"
    canal = None
    try:
        smtp_log_raw(worker_id, ip, provedor, "    ARACLOUD POOL " + str(ip) + " -> " + mx_ip + ":25 (host=" + mx_host + ")")
        canal = pool.acquire_channel(mx_ip, 25, timeout=timeout)
        if canal is None:
            return None, None, "pool_exhausted"
        banner = _ler_banner_com_deadline(canal, timeout_total=max(10, timeout))
        smtp_log_raw(worker_id, ip, provedor, "    Banner: " + str(banner)[:90])
        if banner and banner.startswith("220"):
            return canal, banner, "direct_tcpip"
        fechar_canal(canal)
        canal = None
        return None, None, "banner_invalido"
    except socket.timeout:
        smtp_log_raw(worker_id, ip, provedor, "    TIMEOUT em " + mx_host + " (" + mx_ip + ") via " + str(ip))
        fechar_canal(canal)
        canal = None
        return None, None, "timeout"
    except Exception as e:
        smtp_log_raw(worker_id, ip, provedor, "    ERRO proxy " + str(ip) + ": " + str(e)[:110])
        fechar_canal(canal)
        canal = None
        return None, None, "erro"

def obter_socket_para_mx(mx_list, provedor, worker_ctx):
    if not mx_list:
        return None, None, None
    timeout = get_timeout(provedor)
    for mx_host in mx_list:
        if GLOBAL.get("emergency_stop"):
            break
        sock, banner, status = tentar_conexao_via_aracloud(worker_ctx, mx_host, timeout, provedor)
        if sock is not None:
            return sock, mx_host, status
    return None, None, None

# --- HANDSHAKE SMTP (SEM ENVIO DE DATA) ---
def handshake_smtp(sock, mx_host, worker_id="---", worker_ip="---", provedor="---"):
    ehlo = "check." + (provedor or "validator.local")
    t0 = time.time()
    try:
        cmd = "EHLO " + ehlo + "\r\n"
        sock.sendall(cmd.encode())
        smtp_log_raw(worker_id, worker_ip, provedor, "  -> " + cmd.strip())
        ehlo_resp = recv_smtp(sock)
        dt = time.time() - t0
        ehlo_text = "\n".join(ehlo_resp) if ehlo_resp else ""
        smtp_log_raw(worker_id, worker_ip, provedor, "   <- EHLO (" + "{:.1f}".format(dt) + "s): " + ehlo_text[:150])
        if not ehlo_resp:
            return sock, False
        if not ehlo_resp[0].startswith("250"):
            return sock, False
        if "STARTTLS" in ehlo_text.upper():
            smtp_log_raw(worker_id, worker_ip, provedor, "  🔐 Tentando STARTTLS...")
            sock.sendall(b"STARTTLS\r\n")
            tls_resp = recv_smtp(sock)
            if tls_resp and tls_resp[0].startswith("220"):
                try:
                    is_channel = False
                    try:
                        import paramiko as _pk
                        is_channel = isinstance(sock, _pk.Channel)
                    except Exception:
                        pass
                    if is_channel:
                        sock = SSLChannelWrapper(sock, server_hostname=mx_host)
                    else:
                        ctx = criar_contexto_tls()
                        sock = ctx.wrap_socket(sock, server_hostname=mx_host)
                    sock.sendall(("EHLO " + ehlo + "\r\n").encode())
                    ehlo2_resp = recv_smtp(sock)
                    if not ehlo2_resp or not ehlo2_resp[0].startswith("250"):
                        smtp_log_raw(worker_id, worker_ip, provedor, "  🛑 EHLO PÓS-TLS REJEITADO: " + str(ehlo2_resp)[:120])
                        return sock, False
                    smtp_log_raw(worker_id, worker_ip, provedor, "  🔐 TLS estabelecido")
                except Exception as e:
                    smtp_log_raw(worker_id, worker_ip, provedor, "  ❌ TLS handshake falhou: " + str(e)[:120])
                    return sock, False
            else:
                reason = tls_resp[0] if tls_resp else "sem resposta"
                smtp_log_raw(worker_id, worker_ip, provedor, "  ⚠️ STARTTLS rejeitado: " + reason)
                return sock, False
    except Exception as e:
        smtp_log_raw(worker_id, worker_ip, provedor, "  💥 Handshake excecao: " + repr(e)[:140])
        return sock, False
    return sock, True

# --- DOWNLOAD DE EMAILS ---
def listar_ficheiros_repo():
    if GLOBAL.get("repo_files_cache"):
        return GLOBAL["repo_files_cache"]
    api = HfApi(token=HF_TOKEN)
    ultima = None
    for tentativa in range(4):
        try:
            with GLOBAL_HF_SEMAPHORE:
                todos = list(api.list_repo_files(HF_TRADER_REPO, repo_type="dataset"))
                GLOBAL["repo_files_cache"] = todos
                return todos
        except Exception as e:
            ultima = e
            debug_log("list_repo_files tentativa " + str(tentativa + 1) + ": " + str(e)[:200])
            time.sleep(10 * (tentativa + 1))
    raise ultima if ultima else RuntimeError("list_repo_files falhou")

def download_hf_com_retry(repo_id, filename, repo_type, max_retries=4):
    ultima = None
    for tentativa in range(max_retries):
        if GLOBAL.get("emergency_stop"):
            raise RuntimeError("emergency_stop")
        try:
            with GLOBAL_HF_SEMAPHORE:
                return hf_hub_download(repo_id=repo_id, filename=filename, repo_type=repo_type, token=HF_TOKEN, etag_timeout=60)
        except Exception as e:
            ultima = e
            texto = str(e).lower()
            espera = 30 if ("429" in texto or "rate" in texto or "too many" in texto) else (2 ** tentativa)
            debug_log("hf retry " + str(tentativa + 1) + " " + filename + " : " + str(e)[:180])
            time.sleep(espera)
    raise ultima if ultima else RuntimeError("download_hf_com_retry falhou")

def descobrir_provedores_reais():
    todos = listar_ficheiros_repo()
    provs = set()
    for f in todos:
        if f.startswith("Trader_Emails/") and f.endswith(".parquet"):
            parts = f.split("/")
            if len(parts) >= 2 and parts[1]:
                provs.add(parts[1])
    provs = provs.intersection(PROVEDORES_66_TESTADOS)
    dizer("  " + str(len(provs)) + " provedores activos (filtrado para 66)")
    GLOBAL["prov_total"] = len(provs)
    if not provs:
        raise RuntimeError("Nenhum provedor encontrado em " + HF_TRADER_REPO)
    return sorted(provs)

def resolver_mx_um(prov):
    try:
        ans = dns.resolver.resolve(prov, 'MX')
        mxs = sorted([(r.preference, str(r.exchange).rstrip('.')) for r in ans])
        if mxs:
            return prov, [mm[1] for mm in mxs]
        return prov, None
    except Exception as e:
        debug_log("resolver_mx_um " + str(prov) + " erro: " + str(e)[:120])
        return prov, None

def resolver_mxs_paralelo(provedores):
    dizer("A resolver MX de " + str(len(provedores)) + " provedores...")
    out = {}
    trabalhadores = max(8, min(WORKERS_MX, len(provedores) or 1, 64))
    with concurrent.futures.ThreadPoolExecutor(max_workers=trabalhadores) as ex:
        for prov, mxs in ex.map(resolver_mx_um, provedores):
            if mxs:
                out[prov] = mxs
    GLOBAL["mx_found"] = len(out)
    dizer("Provedores com MX valido: " + str(len(out)) + " | MXs totais: " + str(GLOBAL["mx_found"]))
    return out

def _heartbeat_snapshot(evento_parar):
    ultimo = -1
    while not evento_parar.is_set():
        try:
            n = 0
            if os.path.isdir(DIR_REPO):
                for _r, _d, fs in os.walk(DIR_REPO):
                    for f in fs:
                        if f.endswith(".parquet"):
                            n += 1
            if n != ultimo:
                dizer("  ... snapshot em curso: " + str(n) + " parquets")
                ultimo = n
        except Exception:
            pass
        evento_parar.wait(30)

def baixar_snapshot_repo():
    if not USAR_SNAPSHOT_PRIMEIRO:
        return None
    padroes = ["Trader_Emails/", "Trader_Emails/*/", "Trader_Emails/*/*/", "Trader_Emails/*.parquet", "Trader_Emails/**/*.parquet"]
    os.makedirs(DIR_REPO, exist_ok=True)
    evento = threading.Event()
    hb = threading.Thread(target=_heartbeat_snapshot, args=(evento,), daemon=True)
    hb.start()
    resultado = None
    try:
        for tentativa in range(3):
            if GLOBAL.get("emergency_stop"):
                break
            try:
                dizer("  snapshot_download tentativa " + str(tentativa + 1) + "/3 ...")
                inicio = time.time()
                local = snapshot_download(
                    repo_id=HF_TRADER_REPO, repo_type="dataset", token=HF_TOKEN,
                    allow_patterns=padroes, local_dir=DIR_REPO,
                    max_workers=max(8, min(SNAPSHOT_MAX_WORKERS, 32)), etag_timeout=60
                )
                decorrido = time.time() - inicio
                contar = sum(1 for _r, _d, fs in os.walk(local or DIR_REPO) for f in fs if f.endswith(".parquet"))
                dizer("  Snapshot OK em " + "{:.0f}".format(decorrido) + "s (" + str(contar) + " parquets)")
                resultado = local or DIR_REPO
                GLOBAL["snapshot_ok"] = True
                break
            except Exception as e:
                dizer("  snapshot_download falhou: " + str(e)[:200])
                time.sleep(20 * (tentativa + 1))
    except Exception as e:
        debug_log("baixar_snapshot_repo outer: " + str(e))
    finally:
        evento.set()
    return resultado

def baixar_todos_emails_paralelo(provedores):
    dizer("FASE 2C - Download HuggingFace (snapshot) + extraccao de emails")
    os.makedirs(DIR_EMAILS, exist_ok=True)
    todos = listar_ficheiros_repo()
    por_prov = defaultdict(list)
    for f in todos:
        if f.endswith(".parquet") and f.startswith("Trader_Emails/"):
            parts = f.split("/")
            if len(parts) >= 2 and parts[1] in provedores:
                por_prov[parts[1]].append(f)
    args = [(p, por_prov[p]) for p in provedores if p in por_prov]
    GLOBAL["pq_total"] = sum(len(v) for v in por_prov.values())
    dizer("  Parquets identificados: " + str(GLOBAL['pq_total']) + " em " + str(len(args)) + " provedores")
    
    raiz_local = baixar_snapshot_repo()
    itens_args = []
    for p, rels in args:
        itens = []
        for rel in rels:
            local_path = os.path.join(raiz_local, rel) if raiz_local and os.path.exists(os.path.join(raiz_local, rel)) else None
            itens.append((rel, local_path))
        itens_args.append((p, itens))
    
    if not itens_args:
        dizer("  Nenhum provedor precisa de processamento.")
        return
    
    if GLOBAL.get("emergency_stop"):
        return
    
    trabalhadores = max(8, min(WORKERS_DOWNLOAD, len(itens_args) or 1, 32))
    with concurrent.futures.ThreadPoolExecutor(max_workers=trabalhadores) as ex:
        futs = [ex.submit(processar_provedor_emails, a) for a in itens_args]
        for fu in concurrent.futures.as_completed(futs):
            try:
                fu.result()
            except Exception as e:
                debug_log("processar_provedor_emails: " + str(e))
            if GLOBAL.get("emergency_stop"):
                break
    
    dizer("  Emails extraidos: " + "{:,}".format(GLOBAL['emails_read']))
    dizer("  Parquets processados: " + str(GLOBAL['pq_downloaded']) + "/" + str(GLOBAL['pq_total']) + " | falhas: " + str(GLOBAL['pq_falhados']))

def processar_provedor_emails(args):
    prov, itens = args
    if GLOBAL.get("emergency_stop"):
        return prov, 0
    path = os.path.join(DIR_EMAILS, prov + ".txt")
    if os.path.exists(path) and os.path.getsize(path) > 0:
        try:
            with open(path, "r", encoding="utf-8", errors="ignore") as f:
                n = sum(1 for _ in f)
            with GLOBAL["stats_lock"]:
                GLOBAL["pq_downloaded"] += len(itens)
                GLOBAL["prov_processed"] += 1
                GLOBAL["emails_read"] += n
            return prov, n
        except Exception:
            pass
    os.makedirs(DIR_EMAILS, exist_ok=True)
    temp_path = path + ".tmp"
    seen = set()
    total = 0
    ok_pq = 0
    falha_pq = 0
    try:
        with open(temp_path, "w", encoding="utf-8") as fout:
            for rel, local in itens:
                if GLOBAL.get("emergency_stop"):
                    break
                origem = None
                veio_do_snapshot = False
                pf = None
                try:
                    if local and os.path.exists(local):
                        origem = local
                        veio_do_snapshot = True
                    else:
                        origem = download_hf_com_retry(HF_TRADER_REPO, rel, "dataset")
                    pf = pq.ParquetFile(origem)
                    nomes = pf.schema_arrow.names
                    col = None
                    for c in nomes:
                        if str(c).lower() == "email":
                            col = c
                            break
                    if col is None:
                        for c in nomes:
                            try:
                                if str(pf.schema_arrow.field(c).type) == "string":
                                    col = c
                                    break
                            except Exception:
                                continue
                    if col is None:
                        falha_pq += 1
                        continue
                    buf = []
                    for batch in pf.iter_batches(batch_size=50000, columns=[col]):
                        if GLOBAL.get("emergency_stop"):
                            break
                        try:
                            valores = batch.column(0).to_pylist()
                        except Exception:
                            continue
                        for v in valores:
                            if v is None:
                                continue
                            e = str(v).strip().lower()
                            if "@" not in e or e in seen or e.startswith("@") or e.endswith("@"):
                                continue
                            seen.add(e)
                            buf.append(e)
                            total += 1
                            if len(buf) >= 10000:
                                fout.write("\n".join(buf) + "\n")
                                buf = []
                    if buf:
                        fout.write("\n".join(buf) + "\n")
                        buf = []
                    ok_pq += 1
                except Exception as e:
                    falha_pq += 1
                    debug_log("parquet " + str(rel) + " (" + str(prov) + "): " + str(e)[:200])
                finally:
                    pf = None
                if APAGAR_PARQUETS_APOS_USO and veio_do_snapshot and origem:
                    try:
                        if os.path.exists(origem):
                            os.remove(origem)
                    except Exception:
                        pass
            fout.flush()
            os.fsync(fout.fileno())
        os.replace(temp_path, path)
    except Exception as e:
        debug_log("processar " + str(prov) + ": " + str(e)[:200])
        try:
            if os.path.exists(temp_path):
                os.remove(temp_path)
        except Exception:
            pass
    try:
        gc.collect()
    except Exception:
        pass
    with GLOBAL["stats_lock"]:
        GLOBAL["pq_downloaded"] += ok_pq
        GLOBAL["pq_falhados"] += falha_pq
        GLOBAL["prov_processed"] += 1
        GLOBAL["emails_read"] += total
    return prov, total

# --- VALIDAÇÃO SMTP (CORE - SEM DATA) ---
def validar_batch_emails(worker_ctx, provedor, mx_list, batch_emails):
    worker_id = worker_ctx.get("worker_id", "---")
    worker_ip = worker_ctx.get("ip", "---")
    unknowns_found = 0
    
    sock, mx_host, via = obter_socket_para_mx(mx_list, provedor, worker_ctx)
    if sock is None:
        return 0
    
    try:
        # Handshake
        sock, hs_ok = handshake_smtp(sock, mx_host, worker_id, worker_ip, provedor)
        if not hs_ok:
            fechar_canal(sock)
            return 0
        
        # MAIL FROM:<> (Null Sender - OBRIGATÓRIO antes de RCPT TO, mas NÃO envia email)
        sock.sendall(b"MAIL FROM:<>\r\n")
        smtp_log_raw(worker_id, worker_ip, provedor, "  -> MAIL FROM:<>")
        mf_resp = recv_smtp(sock)
        smtp_log_raw(worker_id, worker_ip, provedor, "   <- MAIL FROM: " + str(mf_resp)[:140])
        
        if not mf_resp:
            fechar_canal(sock)
            return 0
        
        if not mf_resp[0].startswith("250"):
            # Fallback: alguns servidores rejeitam null sender
            sock.sendall(b"MAIL FROM:<verify@check.local>\r\n")
            smtp_log_raw(worker_id, worker_ip, provedor, "  -> MAIL FROM:<verify@check.local>")
            mf_resp = recv_smtp(sock)
            smtp_log_raw(worker_id, worker_ip, provedor, "   <- MAIL FROM: " + str(mf_resp)[:140])
            if not mf_resp or not mf_resp[0].startswith("250"):
                fechar_canal(sock)
                return 0
        
        # RCPT TO Loop
        for email in batch_emails:
            if GLOBAL.get("emergency_stop"):
                break
            
            if email in GLOBAL["user_unknowns"]:
                continue
            
            GLOBAL["emails_checked_count"] += 1
            
            try:
                sock.sendall(("RCPT TO:<" + email + ">\r\n").encode())
                smtp_log_raw(worker_id, worker_ip, provedor, "  -> RCPT TO: <" + email + ">")
                rr = recv_smtp(sock)
                smtp_log_raw(worker_id, worker_ip, provedor, "   <- RCPT: " + str(rr)[:140])
                
                if not rr:
                    smtp_log_raw(worker_id, worker_ip, provedor, "🔌 CONEXÃO FECHADA (RCPT vazio)")
                    break
                
                smtp_code = 0
                try:
                    smtp_code = int(rr[0][:3])
                except Exception:
                    pass
                smtp_message = " ".join(rr)
                
                classe, motivo = classificar_resposta_smtp(smtp_code, smtp_message, provedor)
                
                if classe == "USER_UNKNOWN":
                    unknowns_found += 1
                    salvar_unknown(email, provedor)
                    smtp_log_raw(worker_id, worker_ip, provedor, "  👻 USER_UNKNOWN: " + email)
                elif classe == "ACEITE":
                    pass  # Email válido, não fazer nada
                elif classe in ("CONEXAO_FECHADA", "BLACKLIST"):
                    smtp_log_raw(worker_id, worker_ip, provedor, "🛑 Erro fatal: " + classe + " - a abortar batch")
                    break
                elif classe == "TOO_MANY":
                    smtp_log_raw(worker_id, worker_ip, provedor, "⚠️ TOO_MANY - a parar batch")
                    break
                    
                time.sleep(0.1)
                
            except Exception as e:
                smtp_log_raw(worker_id, worker_ip, provedor, "  RCPT erro: " + str(e)[:140])
                break
        
        # RSET + QUIT - NÃO enviar DATA
        try:
            sock.sendall(b"RSET\r\n")
            recv_smtp(sock, timeout=3)
            sock.sendall(b"QUIT\r\n")
            recv_smtp(sock, timeout=3)
        except Exception:
            pass
            
    except Exception as e:
        debug_log("validar_batch_emails " + provedor + ": " + str(e))
    finally:
        fechar_canal(sock)
    
    return unknowns_found

# --- WORKER LOOP ---
def worker_loop_validacao(worker_ctx, mxs):
    worker_id = worker_ctx.get("worker_id", "---")
    worker_ip = worker_ctx.get("ip", "---")
    idx = worker_ctx.get("idx", 0)
    
    todos = sorted(mxs.keys())
    if not todos:
        with GLOBAL["workers_lock"]:
            GLOBAL["workers_ativos"] = max(0, GLOBAL.get("workers_ativos", 0) - 1)
        return
    
    rot = idx % len(todos)
    providers_queue = deque(todos[rot:] + todos[:rot])
    ciclos_sem_acao = 0
    
    smtp_log_raw(worker_id, worker_ip, "-", "WORKER INICIADO (Validação)")
    
    try:
        while providers_queue and not GLOBAL.get("emergency_stop"):
            prov = providers_queue.popleft()
            
            if prov not in mxs or not mxs[prov]:
                continue
            
            # Cooldown check
            with GLOBAL["cooldown_lock"]:
                if GLOBAL["provedor_cooldown"].get(prov, 0) > time.time():
                    providers_queue.append(prov)
                    continue
            
            path = os.path.join(DIR_EMAILS, prov + ".txt")
            if not os.path.exists(path) or os.path.getsize(path) == 0:
                continue
            
            # Offset
            with GLOBAL["offsets_lock"]:
                offset = GLOBAL["offsets_por_provedor"].get(prov, 0)
            
            total_linhas = 0
            try:
                with open(path, "r", encoding="utf-8", errors="ignore") as f:
                    for _ in f:
                        total_linhas += 1
            except Exception:
                total_linhas = 0
            
            if offset >= total_linhas:
                continue
            
            # Batch size
            rcpt_limit = RCPT_LIMITS.get(prov, RCPT_DEFAULT)
            batch_size = min(rcpt_limit, 100)
            
            emails_batch = []
            try:
                with open(path, "r", encoding="utf-8", errors="ignore") as fh:
                    for _ in range(offset):
                        fh.readline()
                    for line in islice(fh, batch_size * 2):
                        email = line.strip().lower()
                        if email and "@" in email:
                            with GLOBAL["user_unknowns_lock"]:
                                if email not in GLOBAL["user_unknowns"]:
                                    emails_batch.append(email)
                                    if len(emails_batch) >= batch_size:
                                        break
            except Exception as e:
                debug_log("worker_loop ler " + prov + ": " + str(e))
                continue
            
            if not emails_batch:
                salvar_offset(prov, total_linhas)
                ciclos_sem_acao += 1
                if ciclos_sem_acao > len(todos) * 2:
                    time.sleep(10)
                    ciclos_sem_acao = 0
                continue
            
            found = validar_batch_emails(worker_ctx, prov, mxs[prov], emails_batch)
            
            novo_offset = offset + len(emails_batch)
            salvar_offset(prov, novo_offset)
            
            if found > 0:
                dizer("  🔍 " + worker_id + " [" + prov + "]: +" + str(found) + " Unknowns (Total: " + "{:,}".format(len(GLOBAL["user_unknowns"])) + ")")
                ciclos_sem_acao = 0
            else:
                ciclos_sem_acao += 1
            
            # Re-enfileirar se não acabou
            if novo_offset < total_linhas:
                providers_queue.append(prov)
            else:
                smtp_log_raw(worker_id, worker_ip, prov, "✅ Concluído (" + str(total_linhas) + " emails)")
            
            time.sleep(random.uniform(0.5, 2.0))
            
            if ciclos_sem_acao > len(todos) * 2:
                dizer("   " + worker_id + " (" + worker_ip + "): " + str(ciclos_sem_acao) + " ciclos sem ação — a pausar 60s")
                time.sleep(60)
                ciclos_sem_acao = 0
                
    except Exception as e:
        debug_log("worker_loop_validacao " + worker_id + ": " + traceback.format_exc())
    finally:
        smtp_log_raw(worker_id, worker_ip, "-", "WORKER TERMINADO")
        with GLOBAL["workers_lock"]:
            GLOBAL["workers_ativos"] = max(0, GLOBAL.get("workers_ativos", 0) - 1)

# --- FASE DE VALIDAÇÃO ---
def fase_validacao(mxs):
    global ARACLOUD_MGR_SINGLETON
    
    aracloud_mgr = ARACLOUD_MGR_SINGLETON or AracloudManager()
    workers_config = aracloud_mgr.obter_lista_workers()
    
    if not workers_config:
        dizer("  ❌ 0 IPs Aracloud com SMTP funcional. Validação impossível.")
        return
    
    num_ips = len(workers_config)
    dizer("  IPs Aracloud com SMTP OK: " + str(num_ips) + " (10, 11 ou qualquer número é aceite)")
    
    with GLOBAL["vps_quarantine_lock"]:
        n_quar = len(GLOBAL.get("vps_quarantine", {}))
        if n_quar > 0:
            dizer("  VPS em quarentena (porta 25 bloqueada): " + str(n_quar))
    
    GLOBAL["workers"] = workers_config
    with GLOBAL["workers_lock"]:
        GLOBAL["workers_ativos"] = len(workers_config)
    
    threads = []
    for wc in workers_config:
        t = threading.Thread(target=worker_loop_validacao, args=(wc, mxs), daemon=True,
                             name="validator-" + wc.get("worker_id", "w"))
        threads.append(t)
        t.start()
        dizer("  Worker " + wc.get("worker_id") + " iniciado (IP " + wc.get("ip") + ")")
    
    try:
        last_upload = time.time()
        while any(t.is_alive() for t in threads) and not GLOBAL.get("emergency_stop"):
            time.sleep(30)
            n_uk = len(GLOBAL['user_unknowns'])
            n_checked = GLOBAL['emails_checked_count']
            dizer("  📊 Status: " + "{:,}".format(n_uk) + " Unknowns | " + "{:,}".format(n_checked) + " Verificados | " + str(num_ips) + " workers")
            
            if time.time() - last_upload > 600:
                upload_unknowns_hf()
                last_upload = time.time()
    except Exception as e:
        debug_log("fase_validacao espera: " + str(e))

# --- MAIN ---
def main():
    global ARACLOUD_MGR_SINGLETON, LOG_FILE, DEBUG_LOG, SMTP_RAW_LOG
    
    execution_id = reset_global_state()
    os.makedirs(LOG_DIR, exist_ok=True)
    os.makedirs(BASE_LOCAL, exist_ok=True)
    os.makedirs(DIR_EMAILS, exist_ok=True)
    os.makedirs(DIR_ARACLOUD, exist_ok=True)
    
    for fp in [LOG_FILE, DEBUG_LOG, SMTP_RAW_LOG]:
        try:
            open(fp, "w", encoding="utf-8").close()
        except Exception:
            pass
    
    dizer("=" * 70)
    dizer("VERISCOPE VALIDATOR - USER_UNKNOWN HUNTER V23.12-LITE (FIX AUTH)")
    dizer(f"EXEC_ID: {execution_id}")
    dizer(f"BASE_DIR: {BASE_DIR}")
    dizer("=" * 70)
    
    try:
        # 1. Carregar Unknowns existentes
        carregar_unknowns_existentes()
        carregar_offsets()
        
        # 2. Descobrir provedores e resolver MX
        provedores = descobrir_provedores_reais()
        mxs = resolver_mxs_paralelo(provedores)
        
        # 3. Baixar emails
        baixar_todos_emails_paralelo(sorted(mxs.keys()))
        
        # 4. Inicializar Aracloud (com timeout máximo)
        dizer("FASE 2.5 - Aracloud: auth + IP primario + SMTP probe")
        aracloud_mgr = AracloudManager()
        ARACLOUD_MGR_SINGLETON = aracloud_mgr
        total_ips = aracloud_mgr.inicializar()
        
        if total_ips == 0:
            dizer("  ⚠️ AVISO CRÍTICO: nenhum IP Aracloud com SMTP funcional.")
            dizer("  A aguardar até " + str(MAX_WAIT_IPS_SECONDS) + "s por IPs...")
            start_wait = time.time()
            while time.time() - start_wait < MAX_WAIT_IPS_SECONDS:
                with GLOBAL_IP_REG_LOCK:
                    n_ips = len(GLOBAL.get("aracloud_ips_ativos", []))
                if n_ips >= 1:
                    dizer("  ✅ " + str(n_ips) + " IPs disponíveis após " + "{:.0f}".format(time.time() - start_wait) + "s")
                    break
                dizer("  ... " + str(n_ips) + " IPs até agora (" + "{:.0f}".format(time.time() - start_wait) + "s / " + str(MAX_WAIT_IPS_SECONDS) + "s)")
                time.sleep(IP_WAIT_POLL_INTERVAL)
            
            with GLOBAL_IP_REG_LOCK:
                n_final = len(GLOBAL.get("aracloud_ips_ativos", []))
            if n_final == 0:
                dizer("  ❌ ERRO: Nenhum IP Aracloud disponível após timeout. A terminar.")
                return
        
        # 5. Validação
        dizer("FASE 6 - Validação SMTP (Sem envio de DATA)")
        fase_validacao(mxs)
        
    except KeyboardInterrupt:
        GLOBAL["emergency_stop"] = True
        dizer("Interrompido pelo utilizador")
    except Exception as e:
        dizer("ERRO GLOBAL: " + str(e))
        debug_log("main:\n" + traceback.format_exc())
        try:
            traceback.print_exc()
        except Exception:
            pass
    finally:
        GLOBAL["monitor_running"] = False
        try:
            upload_unknowns_hf()
        except Exception as e:
            debug_log("upload_unknowns_hf final: " + str(e))
        
        dizer("")
        dizer("=" * 70)
        dizer("EXECUCAO TERMINADA - " + str(GLOBAL.get('exec_id')))
        dizer("  USER_UNKNOWN     : " + "{:,}".format(len(GLOBAL.get('user_unknowns', set()))))
        dizer("  Emails verificados: " + "{:,}".format(GLOBAL.get('emails_checked_count', 0)))
        with GLOBAL_IP_REG_LOCK:
            ips_at = len(GLOBAL.get('aracloud_ips_ativos', []))
        dizer("  IPs Aracloud     : " + str(ips_at))
        with GLOBAL["vps_quarantine_lock"]:
            n_quar = len(GLOBAL.get('vps_quarantine', {}))
        dizer("  VPS Quarentena   : " + str(n_quar))
        dizer("  STATUS FINAL     : " + str(GLOBAL.get("status", "UNKNOWN")))
        dizer("=" * 70)

if __name__ == "__main__":
    main()
