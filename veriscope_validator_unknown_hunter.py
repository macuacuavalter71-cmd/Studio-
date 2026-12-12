# -*- coding: utf-8 -*-
"""
VERISCOPE VALIDATOR - USER_UNKNOWN HUNTER V23.12-PRO
MOTOR DE CONEXÃO: Restaurado do V23.12 original (SSLChannelWrapper + probe_smtp_outbound)
OBJETIVO: Identificar USER_UNKNOWNs via SMTP Verification (SEM envio de DATA)
VELOCIDADE: Pipelining SMTP + RCPTs Inteligentes
CHECKPOINT: Salva offsets e blacklists para continuação no GitHub Actions
"""
import os, sys, ssl, time, socket, json, ipaddress, subprocess, re, csv, shutil, random, threading, traceback, glob, gc
from datetime import datetime, timezone
from collections import defaultdict, deque
from itertools import islice
import concurrent.futures

def install_packages():
    pkg_import_map = {
        "requests": "requests", "dnspython": "dns", "cryptography": "cryptography",
        "pandas": "pandas", "pyarrow": "pyarrow", "huggingface_hub": "huggingface_hub",
        "psutil": "psutil", "paramiko": "paramiko", "pysocks": "socks"
    }
    for pkg, import_name in pkg_import_map.items():
        try: __import__(import_name)
        except ImportError: subprocess.check_call([sys.executable, "-m", "pip", "install", "-q", pkg])
install_packages()

import logging
for _lg in ["huggingface_hub", "datasets", "fsspec", "httpx", "pyarrow", "urllib3", "asyncio", "filelock", "paramiko"]:
    logging.getLogger(_lg).setLevel(logging.ERROR)
import warnings
warnings.filterwarnings("ignore")

import requests, dns.resolver, psutil
import pyarrow.parquet as pq
from huggingface_hub import HfApi, hf_hub_download, snapshot_download
try: import paramiko
except ImportError: paramiko = None

if os.path.exists("/content") and os.access("/content", os.W_OK):
    BASE_DIR = "/content"
    print("[AMBIENTE] Google Colab detectado.")
else:
    BASE_DIR = os.getcwd()
    print(f"[AMBIENTE] GitHub Actions / Local detectado. Base: {BASE_DIR}")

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
CP_OFFSETS = os.path.join(BASE_LOCAL, "validator_offsets.json")
LOG_FILE = os.path.join(LOG_DIR, "validator.log")
SMTP_RAW_LOG = os.path.join(LOG_DIR, "smtp_raw.txt")

MAX_EXECUTION_SECONDS = 5 * 3600 + 30 * 60
GLOBAL_HF_SEMAPHORE = threading.Semaphore(16)
GLOBAL_FILEWRITE_SEMAPHORE = threading.Semaphore(32)
UNKNOWN_FILE_LOCK = threading.Lock()
GLOBAL_IP_REG_LOCK = threading.Lock()

SMTP_TIMEOUT = 15
SMTP_TIMEOUT_ASIATICO = 30
SMTP_RECV_TIMEOUT = 30
SSH_CONNECT_TIMEOUT = 15
ARACLOUD_AUTH_URL = "https://vhi.servermania.com:5000/v3"

RCPT_LIMITS = {
    "telkomsa.net": 1715, "rock.com": 2126, "walla.com": 1908, "sprintpcs.com": 1000, "pisem.net": 1000, "oranga.fr": 1000,
    "bebo.com": 100, "cemsmail.org": 100, "dreamwiz.com": 100, "google.com": 100, "googlemail.com": 100, "youtube.com": 100,
    "bk.ru": 100, "inbox.ru": 100, "list.ru": 100, "mail.ru": 100, "ukr.net": 100, "yahoo.co.jp": 100, "nate.com": 77, "yeah.net": 79,
    "telus.net": 75, "student.gccisd.net": 47, "amorki.pl": 67, "poczta.onet.pl": 48, "onet.eu": 48, "onet.pl": 48, "op.pl": 48,
    "freemail.hu": 45, "myemailboxmail.com": 50, "trbvm.com": 50, "ya.ru": 36, "qq.com": 33, "vip.qq.com": 30, "foxmail.com": 30,
    "naver.com": 29, "eyou.com": 30, "email.cz": 32, "hot.com": 22, "breakthru.com": 20, "clear.net.nz": 20, "pchome.com.tw": 20,
    "yandex.com": 16, "poczta.pl": 13, "terra.com.br": 13, "yandex.ru": 11, "dodgeit.com": 10,
    "seznam.cz": 2, "gmail.com": 2, "interia.eu": 2, "interia.pl": 2, "poczta.fm": 8, "21cn.com": 3, "docomo.ne.jp": 3, "gaggle.net": 1,
}
RCPT_DEFAULT = 50

PROVEDORES_66_TESTADOS = {
    "telkomsa.net", "rock.com", "walla.com", "sprintpcs.com", "pisem.net", "oranga.fr", "bebo.com", "cemsmail.org", "dreamwiz.com", "google.com",
    "googlemail.com", "youtube.com", "bk.ru", "inbox.ru", "list.ru", "mail.ru", "ukr.net", "yahoo.co.jp", "nate.com", "yeah.net",
    "telus.net", "student.gccisd.net", "amorki.pl", "poczta.onet.pl", "onet.eu", "onet.pl", "op.pl", "freemail.hu", "myemailboxmail.com",
    "trbvm.com", "ya.ru", "qq.com", "vip.qq.com", "foxmail.com", "naver.com", "eyou.com", "email.cz", "hot.com", "breakthru.com",
    "clear.net.nz", "pchome.com.tw", "yandex.com", "poczta.pl", "terra.com.br", "yandex.ru", "dodgeit.com", "seznam.cz", "gmail.com",
    "interia.eu", "interia.pl", "poczta.fm", "libero.it", "virgilio.it", "live.co.uk", "yandex.net", "vipmail.net", "clearwire.net", "i.ua",
    "rambler.ru", "love.com", "univision.com", "qip.ru", "21cn.com", "docomo.ne.jp", "gaggle.net",
}
PROVEDORES_ASIATICOS = {"naver.com", "nate.com", "dreamwiz.com", "qq.com", "foxmail.com", "vip.qq.com", "yeah.net", "21cn.com", "eyou.com", "docomo.ne.jp", "yahoo.co.jp", "pchome.com.tw"}

GLOBAL = {}
UNKNOWN_BUFFER = []
UNKNOWN_BUFFER_LOCK = threading.Lock()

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
        "aracloud_ips_ativos": [], "aracloud_clients_ssh": {},
        "offsets_por_provedor": {}, "offsets_lock": threading.Lock(),
        "rcpt_aprendido": {}, "rcpt_lock": threading.Lock(),
        "emails_read": 0, "provedor_cooldown": {}, "cooldown_lock": threading.Lock(),
        "vps_quarantine": {}, "vps_quarantine_lock": threading.Lock(),
        "hs_ok": 0, "hs_fail": 0
    })
    return execution_id

def dizer(msg, save=True):
    ts = datetime.now().strftime("%H:%M:%S")
    line = f"[{ts}] {msg}"
    print(line, flush=True)
    if save and LOG_FILE and os.path.exists(os.path.dirname(LOG_FILE)):
        try:
            with GLOBAL_FILEWRITE_SEMAPHORE:
                with open(LOG_FILE, "a", encoding="utf-8") as f: f.write(line + "\n")
        except: pass

def smtp_log_raw(worker_id, ip, provedor, msg):
    try:
        if not os.path.exists(LOG_DIR): os.makedirs(LOG_DIR, exist_ok=True)
        ts = datetime.now().strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]
        linha = f"[{ts}] [{worker_id or '---'}] [{ip or '---'}] [{provedor or '---'}] {msg}"
        with GLOBAL_FILEWRITE_SEMAPHORE:
            with open(SMTP_RAW_LOG, "a", encoding="utf-8") as f: f.write(linha + "\n")
    except: pass

def carregar_blacklists():
    dizer("A carregar blacklists de USER_UNKNOWN...")
    unknowns = set()
    if os.path.exists(UNKNOWN_FILE_LOCAL):
        try:
            with open(UNKNOWN_FILE_LOCAL, "r", encoding="utf-8", errors="ignore") as f:
                for row in csv.DictReader(f):
                    if row and "email" in row and row["email"]: unknowns.add(row["email"].lower().strip())
        except: pass
    for p in ["blacklists/user_unknowns_acumulado.csv", "results/user_unknowns_acumulado.csv"]:
        try:
            local = hf_hub_download(repo_id=HF_LOGS_REPO, filename=p, repo_type="dataset", token=HF_TOKEN, force_download=True)
            if local and os.path.exists(local):
                with open(local, "r", encoding="utf-8", errors="ignore") as f:
                    for row in csv.DictReader(f):
                        if row and "email" in row and row["email"]: unknowns.add(row["email"].lower().strip())
        except: pass
    with GLOBAL["user_unknowns_lock"]: GLOBAL["user_unknowns"].update(unknowns)
    dizer(f"  ✅ Blacklist fundida: {len(GLOBAL['user_unknowns']):,} emails inválidos conhecidos (Histórico).")

def carregar_offsets():
    if os.path.exists(CP_OFFSETS):
        try:
            with open(CP_OFFSETS, "r") as f: GLOBAL["offsets_por_provedor"].update(json.load(f))
        except: pass
    try:
        local = hf_hub_download(repo_id=HF_LOGS_REPO, filename="checkpoints/validator_offsets.json", repo_type="dataset", token=HF_TOKEN, force_download=True)
        if local and os.path.exists(local):
            with open(local, "r") as f: GLOBAL["offsets_por_provedor"].update(json.load(f))
    except: pass
    dizer(f"  ✅ Offsets carregados para {len(GLOBAL['offsets_por_provedor'])} provedores.")

def salvar_offset(provedor, offset):
    with GLOBAL["offsets_lock"]: GLOBAL["offsets_por_provedor"][provedor] = offset
    try:
        with GLOBAL_FILEWRITE_SEMAPHORE:
            with open(CP_OFFSETS, "w") as f: json.dump(GLOBAL["offsets_por_provedor"], f)
    except: pass

def upload_checkpoints_hf():
    if not os.path.exists(UNKNOWN_FILE_LOCAL) and not os.path.exists(CP_OFFSETS): return
    try:
        api = HfApi(token=HF_TOKEN)
        if os.path.exists(UNKNOWN_FILE_LOCAL):
            api.upload_file(path_or_fileobj=UNKNOWN_FILE_LOCAL, path_in_repo="blacklists/user_unknowns_acumulado.csv", repo_id=HF_LOGS_REPO, repo_type="dataset", token=HF_TOKEN)
        if os.path.exists(CP_OFFSETS):
            api.upload_file(path_or_fileobj=CP_OFFSETS, path_in_repo="checkpoints/validator_offsets.json", repo_id=HF_LOGS_REPO, repo_type="dataset", token=HF_TOKEN)
        dizer(f"  📤 Checkpoints enviados para HF ({len(GLOBAL['user_unknowns']):,} unknowns)")
    except Exception as e: dizer(f"  ⚠️ Falha upload HF: {str(e)[:80]}")

def salvar_unknown(email, provedor):
    email = email.lower().strip()
    if not email or "@" not in email: return
    with GLOBAL["user_unknowns_lock"]:
        if email in GLOBAL["user_unknowns"]: return
        GLOBAL["user_unknowns"].add(email)
        GLOBAL["unknowns_found_count"] += 1
    with UNKNOWN_BUFFER_LOCK: UNKNOWN_BUFFER.append((email, provedor))

def flush_unknowns_to_disk():
    with UNKNOWN_BUFFER_LOCK:
        if not UNKNOWN_BUFFER: return
        to_write = list(UNKNOWN_BUFFER); UNKNOWN_BUFFER.clear()
    try:
        os.makedirs(os.path.dirname(UNKNOWN_FILE_LOCAL) or ".", exist_ok=True)
        file_exists = os.path.exists(UNKNOWN_FILE_LOCAL) and os.path.getsize(UNKNOWN_FILE_LOCAL) > 0
        with open(UNKNOWN_FILE_LOCAL, "a", encoding="utf-8", newline="") as f:
            writer = csv.writer(f)
            if not file_exists: writer.writerow(["email", "provedor", "primeiro_visto", "vezes_rejeitado"])
            for email, prov in to_write: writer.writerow([email, prov, datetime.now().isoformat(), 1])
    except: pass

def unknowns_writer_thread():
    while GLOBAL.get("monitor_running"):
        time.sleep(5); flush_unknowns_to_disk()
    flush_unknowns_to_disk()

# --- REDE E SMTP ---
def resolver_hostname_para_ip(hostname):
    if not hostname: return None
    try: ipaddress.ip_address(hostname); return hostname
    except ValueError: pass
    try: return socket.gethostbyname(hostname)
    except:
        try:
            ans = dns.resolver.resolve(hostname, 'A')
            return str(ans[0]) if ans else None
        except: return None

def recv_smtp(sock, timeout=None):
    if timeout is None: timeout = SMTP_RECV_TIMEOUT
    deadline = time.time() + timeout
    buf = b""; lines = []
    while True:
        restante = deadline - time.time()
        if restante <= 0: break
        try:
            sock.settimeout(max(0.5, restante))
            data = sock.recv(131072)
        except socket.timeout: break
        except Exception: break
        if not data: break
        buf += data
        while b"\r\n" in buf:
            ln, buf = buf.split(b"\r\n", 1)
            lines.append(ln.decode(errors="ignore"))
        if lines:
            m = re.match(r"^(\d{3})([- ]?)(.*)$", lines[-1])
            if m and m.group(2) != "-": break
    if buf.strip(): lines.append(buf.decode(errors="ignore").strip())
    resp, cur = [], []
    for s in lines:
        cur.append(s)
        m = re.match(r"^(\d{3})([- ]?)(.*)$", s)
        if m and m.group(2) != "-":
            resp.append(" ".join(cur)); cur = []
    if cur: resp.append(" ".join(cur))
    return resp

def recv_smtp_pipelined(sock, expected_count, timeout=120):
    all_data = b""; deadline = time.time() + timeout; last_progress = time.time()
    while time.time() < deadline:
        try:
            sock.settimeout(5.0)
            chunk = sock.recv(131072)
            if not chunk: time.sleep(0.05); continue
            all_data += chunk; last_progress = time.time()
        except socket.timeout: pass
        except: break
        lines = all_data.split(b"\r\n"); current_resp = []; parsed = []
        for line in lines:
            if not line: continue
            s = line.decode(errors="ignore"); current_resp.append(s)
            m = re.match(r"^(\d{3})([- ]?)(.*)$", s)
            if m and m.group(2) != "-": parsed.append(" ".join(current_resp)); current_resp = []
        if len(parsed) >= expected_count: return parsed[:expected_count]
        if time.time() - last_progress > 15: break
    lines = all_data.split(b"\r\n"); current_resp = []; parsed = []
    for line in lines:
        if not line: continue
        s = line.decode(errors="ignore"); current_resp.append(s)
        m = re.match(r"^(\d{3})([- ]?)(.*)$", s)
        if m and m.group(2) != "-": parsed.append(" ".join(current_resp)); current_resp = []
    return parsed

def classificar_resposta_smtp(smtp_code, smtp_message):
    code = int(smtp_code) if smtp_code else 0
    msg_low = str(smtp_message or "").lower()
    if 200 <= code < 300: return "ACEITE"
    if code == 421: return "CONEXAO_FECHADA"
    if code == 452 or code == 552: return "TOO_MANY"
    if code in (550, 551, 553):
        if any(kw in msg_low for kw in ["user unknown", "no such user", "does not exist", "invalid recipient", "mailbox not found", "unknown user", "recipient rejected", "account not found", "inactive", "disabled"]): return "USER_UNKNOWN"
        return "PERMANENTE"
    if 500 <= code < 600:
        if any(kw in msg_low for kw in ["user unknown", "no such user", "does not exist", "invalid recipient", "mailbox not found", "unknown user", "recipient rejected", "account not found"]): return "USER_UNKNOWN"
        if "too many" in msg_low or "limit" in msg_low: return "TOO_MANY"
        return "PERMANENTE"
    if 400 <= code < 500:
        if "too many" in msg_low or "limit" in msg_low or "throttl" in msg_low or "rate" in msg_low: return "TOO_MANY"
        return "TEMPORARIO"
    return "DESCONHECIDO"

def criar_contexto_tls():
    ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    ctx.check_hostname = False; ctx.verify_mode = ssl.CERT_NONE
    try: ctx.set_ciphers("DEFAULT:@SECLEVEL=1")
    except: pass
    return ctx

# --- SSH POOL & SSL WRAPPER (CRÍTICO PARA STARTTLS EM TÚNEL) ---
class SSHTransportPool:
    def __init__(self, relay_ip, ssh_connect_kwargs, max_channels=20):
        self.relay_ip = relay_ip; self.ssh_connect_kwargs = ssh_connect_kwargs; self.max_channels = max_channels
        self._transports = []; self._lock = threading.Lock(); self._sem = threading.BoundedSemaphore(max_channels)
    def _create_transport(self):
        try:
            client = paramiko.SSHClient(); client.set_missing_host_key_policy(paramiko.AutoAddPolicy())
            client.connect(hostname=self.relay_ip, **self.ssh_connect_kwargs)
            transport = client.get_transport(); transport.set_keepalive(15)
            return {"client": client, "transport": transport}
        except: return None
    def acquire_channel(self, dest_ip, dest_port, timeout=15):
        if not self._sem.acquire(timeout=timeout): return None
        slot = None
        with self._lock:
            for t in self._transports:
                if t["transport"] and t["transport"].is_active(): slot = t; break
            if not slot and len(self._transports) < 4:
                new_t = self._create_transport()
                if new_t: self._transports.append(new_t); slot = new_t
        if not slot: self._sem.release(); return None
        try:
            chan = slot["transport"].open_channel("direct-tcpip", (dest_ip, dest_port), ("127.0.0.1", 0), timeout=timeout)
            chan.settimeout(timeout); chan._pool = self; chan._slot = slot; return chan
        except: self._sem.release(); return None
    def release_channel(self, chan):
        try: chan.close()
        except: pass
        try: self._sem.release()
        except: pass

class SSLChannelWrapper:
    def __init__(self, channel, server_hostname, handshake_timeout=20):
        self._channel = channel; ctx = criar_contexto_tls()
        self._incoming = ssl.MemoryBIO(); self._outgoing = ssl.MemoryBIO()
        self._sslobj = ctx.wrap_bio(self._incoming, self._outgoing, server_hostname=server_hostname)
        self._handshake_timeout = handshake_timeout; self._fazer_handshake()
    def _escoar_saida(self):
        while True:
            data = self._outgoing.read()
            if not data: break
            try: self._channel.sendall(data)
            except: return
    def _alimentar_entrada(self, timeout):
        if timeout is None or timeout <= 0: timeout = 10
        self._channel.settimeout(timeout)
        try: data = self._channel.recv(65536)
        except socket.timeout: raise
        if not data: self._incoming.write_eof(); return False
        self._incoming.write(data); return True
    def _fazer_handshake(self):
        fim = time.time() + self._handshake_timeout
        while True:
            try: self._sslobj.do_handshake(); self._escoar_saida(); return
            except ssl.SSLWantReadError:
                self._escoar_saida()
                if time.time() >= fim: raise socket.timeout("TLS handshake timeout")
                self._alimentar_entrada(max(1.0, fim - time.time()))
            except ssl.SSLWantWriteError: self._escoar_saida()
            except ssl.SSLError:
                try: self._channel.close()
                except: pass
                raise
    def sendall(self, data):
        view = memoryview(data) if not isinstance(data, memoryview) else data
        total = len(view); enviado = 0
        while enviado < total:
            try: enviado += self._sslobj.write(view[enviado:]); self._escoar_saida()
            except ssl.SSLWantWriteError: self._escoar_saida()
    def recv(self, n=65536):
        while True:
            try: out = self._sslobj.read(n); self._escoar_saida(); return out
            except ssl.SSLWantReadError:
                self._escoar_saida()
                if not self._alimentar_entrada(self._channel.gettimeout() or 10): return b""
            except ssl.SSLWantWriteError: self._escoar_saida()
    def settimeout(self, t):
        try: self._channel.settimeout(t)
        except: pass
    def gettimeout(self):
        try: return self._channel.gettimeout()
        except: return None
    def close(self):
        try: self._sslobj.unwrap()
        except: pass
        try: self._channel.close()
        except: pass

def ip_publico_valido(ip):
    if not ip: return False
    try:
        partes = [int(p) for p in str(ip).split(".")]
        if len(partes) != 4: return False
        a, b = partes[0], partes[1]
        if a in (0, 10, 127, 255) or (a == 172 and 16 <= b <= 31) or (a == 192 and b == 168): return False
        return True
    except: return False

# --- PROBE SMTP (CRÍTICO) ---
PROBE_MXS = [("mxs.mail.ru", 25), ("gmail-smtp-in.l.google.com", 25)]
def _ler_banner_com_deadline(canal, timeout_total=20):
    buf = b""; fim = time.time() + timeout_total
    while time.time() < fim:
        try:
            canal.settimeout(max(0.5, fim - time.time()))
            d = canal.recv(4096)
        except socket.timeout:
            if buf: break
            continue
        except: break
        if not d: break
        buf += d
        lines = buf.split(b"\r\n")
        if len(lines) >= 2 and lines[-1] == b"":
            final_line = lines[-2].decode(errors="ignore")
            if len(final_line) >= 4 and final_line[:3].isdigit() and final_line[3] == ' ': break
    txt = buf.decode(errors="ignore").strip()
    return txt if txt else None

def probe_smtp_outbound(pool):
    for host, porta in PROBE_MXS:
        mx_ip = resolver_hostname_para_ip(host)
        if not mx_ip: continue
        canal = None
        try:
            canal = pool.acquire_channel(mx_ip, porta, timeout=10)
            if canal is None: continue
            banner = _ler_banner_com_deadline(canal, timeout_total=12)
            if banner and banner.startswith("220"): return True
        except: pass
        finally:
            if canal is not None:
                try: canal.close()
                except: pass
    return False

def fechar_canal(canal):
    if canal is None: return
    pool = getattr(canal, "_pool", None)
    if pool is not None: pool.release_channel(canal); return
    try: canal.close()
    except: pass

# --- ARACLOUD MANAGER ---
class AracloudManager:
    def __init__(self):
        self.auth_url = ARACLOUD_AUTH_URL; self.tokens = {}; self.compute_urls = {}
    def _carregar_credenciais_hf(self):
        os.makedirs(DIR_ARACLOUD, exist_ok=True); credenciais = {}
        try:
            api = HfApi(token=HF_TOKEN); fs = list(api.list_repo_files(repo_id=HF_ARACLOUD_REPO, repo_type="dataset"))
            pastas = sorted({f.split("/")[0] for f in fs if f.startswith("servidor-") and "/" in f})
            for pasta in pastas:
                fcred = pasta + "/credenciais.json"; fpem = pasta + "/k.pem"
                if fcred not in fs: continue
                fcontas = next((pasta + "/" + c for c in ["Contas.json", "contas.json", "conta.json"] if pasta + "/" + c in fs), None)
                local_cred = hf_hub_download(repo_id=HF_ARACLOUD_REPO, filename=fcred, repo_type="dataset", token=HF_TOKEN, force_download=True)
                with open(local_cred, "r", encoding="utf-8") as f: dados = json.load(f)
                if "api" not in dados: dados["api"] = {}
                if fcontas:
                    local_contas = hf_hub_download(repo_id=HF_ARACLOUD_REPO, filename=fcontas, repo_type="dataset", token=HF_TOKEN, force_download=True)
                    with open(local_contas, "r", encoding="utf-8") as f: cd = json.load(f)
                    for k in ("domain_id", "project_id", "identity_url"):
                        if k in cd: dados["api"][k] = cd[k]
                pem_path = hf_hub_download(repo_id=HF_ARACLOUD_REPO, filename=fpem, repo_type="dataset", token=HF_TOKEN, force_download=True) if fpem in fs else ""
                credenciais[pasta] = {"cred": dados, "pem_path": pem_path}
        except: pass
        return credenciais
    def _autenticar(self, nome_conta, cred):
        api = cred.get("api", {}); user = api.get("utilizador") or api.get("user", ""); password = api.get("password") or api.get("pass", "")
        domain_id = api.get("domain_id", "default"); project_id = api.get("project_id", "")
        auth_url = (api.get("identity_url") or self.auth_url).rstrip("/")
        if not user or not password: return None
        identity = {"methods": ["password"], "password": {"user": {"name": user, "domain": {"id": domain_id}, "password": password}}}
        try:
            token = None; catalog = []
            if project_id:
                r = requests.post(auth_url + "/auth/tokens", json={"auth": {"identity": identity, "scope": {"project": {"id": project_id}}}}, timeout=30, verify=False)
                if r.status_code in (200, 201): token = r.headers.get("X-Subject-Token"); catalog = r.json().get("token", {}).get("catalog", [])
            if not token:
                r1 = requests.post(auth_url + "/auth/tokens", json={"auth": {"identity": identity}}, timeout=30, verify=False)
                if r1.status_code not in (200, 201): return None
                t1 = r1.headers.get("X-Subject-Token")
                rp = requests.get(auth_url + "/auth/projects", headers={"X-Auth-Token": t1}, timeout=30, verify=False)
                projects = rp.json().get("projects", []) if rp.status_code == 200 else []
                if not projects: return None
                pid = project_id or projects[0].get("id")
                r2 = requests.post(auth_url + "/auth/tokens", json={"auth": {"identity": identity, "scope": {"project": {"id": pid}}}}, timeout=30, verify=False)
                if r2.status_code not in (200, 201): return None
                token = r2.headers.get("X-Subject-Token"); catalog = r2.json().get("token", {}).get("catalog", [])
            if token:
                self.tokens[nome_conta] = token
                for service in catalog:
                    if service.get("type") == "compute":
                        for ep in service.get("endpoints", []):
                            if ep.get("interface") == "public": self.compute_urls[nome_conta] = ep.get("url", "").rstrip("/")
                return token
        except: pass
        return None
    def _abrir_ssh(self, ip, pem_path):
        if not pem_path or not os.path.exists(pem_path): return None, None
        for usuario in ("ubuntu", "root"):
            try:
                client = paramiko.SSHClient(); client.set_missing_host_key_policy(paramiko.AutoAddPolicy())
                client.connect(hostname=ip, username=usuario, key_filename=pem_path, timeout=SSH_CONNECT_TIMEOUT, allow_agent=False, look_for_keys=False)
                return client, usuario
            except: pass
        return None, None
    def inicializar(self):
        dizer("🚀 A inicializar Aracloud..."); creds = self._carregar_credenciais_hf(); total_ips = 0
        for nome, dados in creds.items():
            if GLOBAL.get("emergency_stop"): break
            if not self._autenticar(nome, dados["cred"]): continue
            comp_url = self.compute_urls.get(nome)
            if not comp_url: continue
            try:
                r = requests.get(comp_url + "/servers/detail", headers={"X-Auth-Token": self.tokens[nome]}, timeout=30, verify=False)
                servers = r.json().get("servers", [])
                if not servers: continue
                ips = [a["addr"] for lst in servers[0].get("addresses", {}).values() for a in lst if a.get("version") == 4 and ip_publico_valido(a["addr"])]
                for ip in ips:
                    client, usuario = self._abrir_ssh(ip, dados["pem_path"])
                    if client is None: continue
                    pool = SSHTransportPool(ip, {"username": usuario, "key_filename": dados["pem_path"], "timeout": SSH_CONNECT_TIMEOUT, "allow_agent": False, "look_for_keys": False})
                    pool._transports.append({"client": client, "transport": client.get_transport()})
                    
                    # PROBE SMTP (SÓ ADICIONA SE PORTA 25 ESTIVER ABERTA)
                    smtp_ok = probe_smtp_outbound(pool)
                    if not smtp_ok:
                        dizer(f"  🛑 {nome} ({ip}): SSH OK mas PORTA 25 BLOQUEADA - Quarentena")
                        with GLOBAL["vps_quarantine_lock"]: GLOBAL["vps_quarantine"][ip] = {"nome": nome}
                        continue
                        
                    with GLOBAL["aracloud_lock"]:
                        GLOBAL["aracloud_contas"][nome] = {"pool": pool, "ip": ip, "client": client}
                        GLOBAL["aracloud_ips_ativos"].append(ip)
                    total_ips += 1
                    dizer(f"  ✅ IP {ip} ({nome}) conectado via SSH + SMTP OK")
                    break
            except: pass
        return total_ips

def baixar_emails_provedores(provedores):
    dizer(f"📥 A baixar emails para {len(provedores)} provedores...")
    os.makedirs(DIR_EMAILS, exist_ok=True); os.makedirs(DIR_REPO, exist_ok=True)
    try: snapshot_download(repo_id=HF_TRADER_REPO, repo_type="dataset", token=HF_TOKEN, allow_patterns=["Trader_Emails/**/*.parquet"], local_dir=DIR_REPO, max_workers=16)
    except: pass
    for prov in provedores:
        path_txt = os.path.join(DIR_EMAILS, prov + ".txt")
        if os.path.exists(path_txt) and os.path.getsize(path_txt) > 0: continue
        parquets = glob.glob(os.path.join(DIR_REPO, "Trader_Emails", prov, "*.parquet"))
        emails = set()
        for pq_file in parquets:
            try:
                pf = pq.ParquetFile(pq_file)
                for batch in pf.iter_batches(columns=["email"]):
                    for val in batch.column(0).to_pylist():
                        if val and "@" in str(val): emails.add(str(val).strip().lower())
            except: pass
        if emails:
            with open(path_txt, "w", encoding="utf-8") as f: f.write("\n".join(emails))
            GLOBAL["emails_read"] += len(emails)

def tentar_conexao_via_aracloud(worker_ctx, mx_host, timeout, provedor):
    ip = worker_ctx.get("ip"); pool = worker_ctx.get("pool"); worker_id = worker_ctx.get("worker_id", "---")
    if not pool: return None, None
    mx_ip = resolver_hostname_para_ip(mx_host)
    if not mx_ip: return None, None
    canal = None
    try:
        canal = pool.acquire_channel(mx_ip, 25, timeout=timeout)
        if canal is None: return None, None
        banner = _ler_banner_com_deadline(canal, timeout_total=max(10, timeout))
        if banner and banner.startswith("220"): return canal, banner
        fechar_canal(canal); return None, None
    except:
        fechar_canal(canal); return None, None

def obter_socket_para_mx(mx_list, provedor, worker_ctx):
    if not mx_list: return None, None
    timeout = SMTP_TIMEOUT_ASIATICO if provedor in PROVEDORES_ASIATICOS else SMTP_TIMEOUT
    for mx_host in mx_list:
        if GLOBAL.get("emergency_stop"): break
        sock, banner = tentar_conexao_via_aracloud(worker_ctx, mx_host, timeout, provedor)
        if sock is not None: return sock, mx_host
    return None, None

def handshake_smtp(sock, mx_host, worker_id, worker_ip, provedor):
    ehlo = f"check.{provedor}"
    try:
        sock.sendall(f"EHLO {ehlo}\r\n".encode())
        ehlo_resp = recv_smtp(sock)
        if not ehlo_resp or not ehlo_resp[0].startswith("250"): return sock, False
        ehlo_text = " ".join(ehlo_resp).upper()
        if "STARTTLS" in ehlo_text:
            sock.sendall(b"STARTTLS\r\n")
            tls_resp = recv_smtp(sock)
            if tls_resp and tls_resp[0].startswith("220"):
                try:
                    # CRÍTICO: Usar SSLChannelWrapper para túneis SSH
                    is_channel = isinstance(sock, paramiko.Channel)
                    if is_channel: sock = SSLChannelWrapper(sock, server_hostname=mx_host)
                    else:
                        ctx = criar_contexto_tls()
                        sock = ctx.wrap_socket(sock, server_hostname=mx_host)
                    sock.sendall(f"EHLO {ehlo}\r\n".encode())
                    ehlo2_resp = recv_smtp(sock)
                    if not ehlo2_resp or not ehlo2_resp[0].startswith("250"): return sock, False
                except: return sock, False
            else: return sock, False
    except: return sock, False
    return sock, True

def validar_batch_emails(worker_ctx, provedor, mx_list, batch_emails):
    worker_id = worker_ctx.get("worker_id", "---"); worker_ip = worker_ctx.get("ip", "---")
    sock, mx_host = obter_socket_para_mx(mx_list, provedor, worker_ctx)
    if sock is None: return 0, True
    
    try:
        sock, hs_ok = handshake_smtp(sock, mx_host, worker_id, worker_ip, provedor)
        if not hs_ok:
            GLOBAL["hs_fail"] += 1
            fechar_canal(sock); return 0, True
        GLOBAL["hs_ok"] += 1
        
        sock.sendall(b"MAIL FROM:<>\r\n")
        mf_resp = recv_smtp(sock)
        if not mf_resp or not mf_resp[0].startswith("250"):
            sock.sendall(b"MAIL FROM:<verify@check.local>\r\n")
            mf_resp = recv_smtp(sock)
            if not mf_resp or not mf_resp[0].startswith("250"): fechar_canal(sock); return 0, True

        # PIPELINING
        rcpt_cmds = b"".join(f"RCPT TO:<{email}>\r\n".encode() for email in batch_emails)
        sock.sendall(rcpt_cmds)
        responses = recv_smtp_pipelined(sock, len(batch_emails), timeout=120)
        
        unknowns_found = 0
        emails_to_process = batch_emails[:len(responses)] if len(responses) < len(batch_emails) else batch_emails
        GLOBAL["emails_checked_count"] += len(emails_to_process)

        for email, resp in zip(emails_to_process, responses):
            code = 0
            try: code = int(resp[:3])
            except: pass
            classe = classificar_resposta_smtp(code, resp)
            if classe == "USER_UNKNOWN":
                salvar_unknown(email, provedor); unknowns_found += 1
            elif classe == "TOO_MANY":
                idx = emails_to_process.index(email)
                new_limit = max(5, idx)
                with GLOBAL["rcpt_lock"]: GLOBAL["rcpt_aprendido"][provedor] = new_limit
                break
            elif classe in ("CONEXAO_FECHADA", "BLACKLIST"): break
                
        try: sock.sendall(b"RSET\r\n"); sock.sendall(b"QUIT\r\n")
        except: pass
        return unknowns_found, False
    except: return 0, True
    finally: fechar_canal(sock)

def worker_loop_validacao(worker_ctx, provedores, mxs_map):
    worker_id = worker_ctx.get("worker_id", "W?"); prov_queue = list(provedores); random.shuffle(prov_queue)
    while prov_queue and not GLOBAL.get("emergency_stop"):
        prov = prov_queue.pop(0)
        if prov not in mxs_map: continue
        with GLOBAL["cooldown_lock"]:
            if GLOBAL["provedor_cooldown"].get(prov, 0) > time.time(): prov_queue.append(prov); continue
        path_txt = os.path.join(DIR_EMAILS, prov + ".txt")
        if not os.path.exists(path_txt): continue
        with GLOBAL["offsets_lock"]: offset = GLOBAL["offsets_por_provedor"].get(prov, 0)
        total_lines = sum(1 for _ in open(path_txt, "r", encoding="utf-8", errors="ignore"))
        if offset >= total_lines: continue
        with GLOBAL["rcpt_lock"]: batch_size = GLOBAL["rcpt_aprendido"].get(prov, RCPT_LIMITS.get(prov, RCPT_DEFAULT))
        emails_batch = []
        with open(path_txt, "r", encoding="utf-8", errors="ignore") as f:
            for _ in range(offset): f.readline()
            for line in islice(f, batch_size * 2):
                email = line.strip().lower()
                if email and "@" in email:
                    with GLOBAL["user_unknowns_lock"]:
                        if email not in GLOBAL["user_unknowns"]:
                            emails_batch.append(email)
                            if len(emails_batch) >= batch_size: break
        if not emails_batch: salvar_offset(prov, total_lines); continue
        found, fatal = validar_batch_emails(worker_ctx, prov, mxs_map[prov], emails_batch)
        salvar_offset(prov, offset + len(emails_batch))
        if found > 0: dizer(f"  🔍 {worker_id} [{prov}]: +{found} Unknowns (Total: {len(GLOBAL['user_unknowns']):,})")
        if offset + len(emails_batch) < total_lines: prov_queue.append(prov)
        time.sleep(0.5)

def main():
    execution_id = reset_global_state()
    os.makedirs(LOG_DIR, exist_ok=True); os.makedirs(BASE_LOCAL, exist_ok=True); os.makedirs(DIR_EMAILS, exist_ok=True)
    dizer("="*70); dizer("VERISCOPE VALIDATOR - USER_UNKNOWN HUNTER V23.12-PRO"); dizer("="*70)
    carregar_blacklists(); carregar_offsets()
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
    baixar_emails_provedores(list(mxs_map.keys()))
    mgr = AracloudManager(); total_ips = mgr.inicializar()
    if total_ips == 0: dizer("❌ ERRO: Nenhum IP Aracloud com porta 25 aberta."); return
    workers = []
    with GLOBAL["aracloud_lock"]:
        for i, (nome, estado) in enumerate(GLOBAL["aracloud_contas"].items()):
            workers.append({"worker_id": f"W{i+1:02d}", "ip": estado["ip"], "pool": estado["pool"], "conta": nome})
    dizer(f"🚀 INICIANDO {len(workers)} WORKERS (PIPELINING + TLS WRAPPER)...")
    threads = []
    for w in workers:
        t = threading.Thread(target=worker_loop_validacao, args=(w, list(mxs_map.keys()), mxs_map), daemon=True)
        threads.append(t); t.start()
    threading.Thread(target=unknowns_writer_thread, daemon=True).start()
    def time_limit_watcher():
        while GLOBAL.get("monitor_running") and not GLOBAL.get("emergency_stop"):
            if time.time() - GLOBAL["start_time"] >= MAX_EXECUTION_SECONDS:
                dizer("⏱️ TIME LIMIT (5h30m) atingido."); GLOBAL["emergency_stop"] = True; break
            time.sleep(30)
    threading.Thread(target=time_limit_watcher, daemon=True).start()
    last_upload = time.time()
    try:
        while any(t.is_alive() for t in threads) and not GLOBAL.get("emergency_stop"):
            time.sleep(30)
            dizer(f"  📊 Status: {len(GLOBAL['user_unknowns']):,} Unknowns | {GLOBAL['emails_checked_count']:,} Verificados | HS OK: {GLOBAL['hs_ok']} / FALHOU: {GLOBAL['hs_fail']}")
            if time.time() - last_upload > 600: upload_checkpoints_hf(); last_upload = time.time()
    except KeyboardInterrupt: GLOBAL["emergency_stop"] = True
    GLOBAL["monitor_running"] = False; time.sleep(6); upload_checkpoints_hf()
    dizer(f"✅ Total de USER_UNKNOWN encontrados: {len(GLOBAL['user_unknowns']):,}"); dizer("FIM DA EXECUÇÃO")

if __name__ == "__main__":
    try: main()
    except Exception as e: traceback.print_exc(); sys.exit(1)
