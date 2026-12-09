"""govgate: a research prototype of governance at the MCP boundary.

Components: synthetic schema/data, label discovery, policy decision point (PDP),
context enforcement point (CEP) with manifest, response enforcement point (REP),
hash-chained audit ledger, and minimal HTTP services speaking an MCP-shaped
JSON-RPC subset (tools/call). It is NOT an implementation of the full MCP
specification and uses no MCP SDK.
"""
import base64, hashlib, hmac, json, os, queue, random, re, threading, time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import http.client

# ----------------------------------------------------------------------------
# Synthetic schema and data
# ----------------------------------------------------------------------------
FIRST = ["Alice", "Bruno", "Carla", "Dmitri", "Elena", "Farid", "Grace", "Hiro", "Ines", "Jamal",
         "Katya", "Liam", "Mei", "Nora", "Omar", "Priya", "Quinn", "Rosa", "Sven", "Tara",
         "Uma", "Victor", "Wen", "Xavier", "Yara", "Zane"]
LAST = ["Abbott", "Banerjee", "Castillo", "Dubois", "Eriksen", "Fontaine", "Gupta", "Hoffmann",
        "Ivanov", "Jensen", "Kowalski", "Lindgren", "Moreau", "Novak", "Okafor", "Petrov",
        "Quist", "Rinaldi", "Sato", "Torres", "Underwood", "Varga", "Whitfield", "Yamada"]
CONDITIONS = ["hypertension", "type 2 diabetes", "asthma", "migraine", "anemia", "arthritis",
              "hypothyroidism", "gastritis", "bronchitis", "insomnia"]
DRUGS = ["metformin", "lisinopril", "salbutamol", "sumatriptan", "levothyroxine", "omeprazole",
         "ibuprofen", "amoxicillin", "atorvastatin", "sertraline"]
EMPLOYERS = ["Northwind Traders", "Contoso Ltd", "Fabrikam Inc", "Globex Corp", "Initech", "Umbrella Co",
             "Hooli", "Vandelay Industries", "Stark Works", "Wayne Supply"]
STREETS = ["Oak St", "Maple Ave", "Cedar Rd", "Pine Ln", "Elm Dr", "Lake Blvd"]
PRODUCTS = ["widget", "gadget", "sprocket", "bracket", "valve", "gasket", "relay", "sensor"]
CATEGORIES = ["hardware", "software", "services", "support"]
COUNTRIES = ["DE", "FR", "IN", "US", "BR", "JP"]
STATUS = ["open", "closed", "pending", "shipped"]
MARITAL = ["single", "married", "divorced", "widowed"]
BLOOD = ["A+", "A-", "B+", "O+", "O-", "AB+"]


def _uid(rng, n):
    return "".join(rng.choice("ABCDEFGHJKLMNPQRSTUVWXYZ23456789") for _ in range(n))


def _gen_fullname(r, i):
    return f"{r.choice(FIRST)} {r.choice(LAST)}{i % 997:03d}"


def _gen_email(r, i):
    return f"{r.choice(FIRST).lower()}.{r.choice(LAST).lower()}{i % 997}@example.org"


def _gen_phone(r, i):
    return f"+1-{r.randint(200, 989)}-{r.randint(200, 989)}-{r.randint(1000, 9999)}"


def _gen_ssn(r, i):
    return f"{r.randint(100, 899)}-{r.randint(10, 99)}-{r.randint(1000, 9999)}"


def _gen_dob(r, i):
    return f"{r.randint(1945, 2005)}-{r.randint(1, 12):02d}-{r.randint(1, 28):02d}"


def _gen_addr(r, i):
    return f"{r.randint(10, 9999)} {r.choice(STREETS)}"


def _gen_employer(r, i):
    return f"{r.choice(EMPLOYERS)} {r.randint(100, 999)}"


def _gen_diag(r, i):
    return f"{r.choice(CONDITIONS)} stage {r.randint(1, 4)} case {r.randint(1000, 9999)}"


def _gen_icd(r, i):
    return f"{r.choice('ABCDEFGHIJKLMNOPQRST')}{r.randint(10, 99)}.{r.randint(0, 9)}"


def _gen_med(r, i):
    return f"{r.choice(DRUGS)} {r.choice([5, 10, 20, 40, 80])}mg"


def _gen_ins(r, i):
    return "INS-" + _uid(r, 8)


def _gen_note(r, i):
    return f"patient reports {r.choice(CONDITIONS)}, started {r.choice(DRUGS)}, follow-up {r.randint(1, 12)} weeks, ref {r.randint(10000, 99999)}"


def _gen_marital(r, i):
    return r.choice(MARITAL)


def _gen_blood(r, i):
    return r.choice(BLOOD)


def _gen_acct(r, i):
    return f"ACC-{r.randint(1000, 9999)}-{r.randint(10, 99)}"


def _gen_credit(r, i):
    return str(r.randint(1, 50) * 1000)


def _gen_risk(r, i):
    return f"{r.random():.3f}"


def _gen_comment(r, i):
    return f"internal review {r.choice(['ok', 'hold', 'escalate'])} batch {r.randint(100, 999)} owner {r.choice(LAST)}"


def _gen_product(r, i):
    return f"{r.choice(PRODUCTS)}-{r.randint(100, 999)}"


def _gen_cat(r, i):
    return r.choice(CATEGORIES)


def _gen_country(r, i):
    return r.choice(COUNTRIES)


def _gen_total(r, i):
    return f"{r.uniform(5, 900):.2f}"


def _gen_created(r, i):
    return f"2025-{r.randint(1, 12):02d}-{r.randint(1, 28):02d}"


def _gen_status(r, i):
    return r.choice(STATUS)


def _gen_qty(r, i):
    return str(r.randint(1, 40))


def _gen_support_email(r, i):
    return r.choice(["help@example.org", "support@example.org", "care@example.org"])


# type -> (label, generator, clear names, abbreviated names)
TYPES = {
    "full_name": ("personal", _gen_fullname, ["full_name", "customer_name"], ["cust_nm", "fn_ln"]),
    "email": ("personal", _gen_email, ["email", "email_address"], ["em_addr", "e_mail"]),
    "phone": ("personal", _gen_phone, ["phone", "mobile_phone"], ["tel_no", "mob_no"]),
    "ssn": ("personal", _gen_ssn, ["ssn", "social_security_number"], ["natl_id", "ss_no"]),
    "dob": ("personal", _gen_dob, ["date_of_birth", "dob"], ["bdt", "birth_dt"]),
    "address": ("personal", _gen_addr, ["home_address", "street_address"], ["res_ln1", "ad_line"]),
    "employer": ("personal", _gen_employer, ["employer_name"], ["emp_org", "co_nm"]),
    "marital": ("personal", _gen_marital, ["marital_status"], ["mar_st", "civil_cd"]),
    "diagnosis": ("health", _gen_diag, ["diagnosis_text", "primary_diagnosis"], ["pt_cond", "cond_desc"]),
    "icd": ("health", _gen_icd, ["icd10_code", "dx_code"], ["cd_a", "cd_b"]),
    "medication": ("health", _gen_med, ["medication", "prescribed_drug"], ["rx_item", "rx_desc"]),
    "insurance": ("health", _gen_ins, ["insurance_id", "policy_member_id"], ["pol_mem", "cov_ref"]),
    "note": ("health", _gen_note, ["clinical_note", "visit_note"], ["vis_txt", "enc_txt"]),
    "blood": ("health", _gen_blood, ["blood_type"], ["bl_grp", "abo_rh"]),
    "account": ("internal", _gen_acct, ["internal_account_code"], ["acct_ref", "ledger_cd"]),
    "credit": ("internal", _gen_credit, ["credit_limit"], ["cr_lim", "cl_amt"]),
    "risk": ("internal", _gen_risk, ["risk_score"], ["rk_sc", "rsk_idx"]),
    "comment": ("internal", _gen_comment, ["internal_comment"], ["int_cmt", "rv_txt"]),
    "product": ("public", _gen_product, ["product_name"], ["prod_nm", "sku_lbl"]),
    "category": ("public", _gen_cat, ["category"], ["cat_cd", "grp_cd"]),
    "country": ("public", _gen_country, ["country"], ["ctry_cd", "reg_cd"]),
    "total": ("public", _gen_total, ["order_total"], ["ord_amt", "tot_val"]),
    "created": ("public", _gen_created, ["created_at"], ["crt_dt", "ins_dt"]),
    "status": ("public", _gen_status, ["status"], ["st_cd", "stat_ix"]),
    "quantity": ("public", _gen_qty, ["quantity"], ["qty_n", "unit_ct"]),
    "support_email": ("public", _gen_support_email, ["support_contact_email"], ["sup_em", "help_addr"]),
}
# share of each label in the generated schema
TYPE_WEIGHTS = {
    "personal": ["full_name", "email", "phone", "ssn", "dob", "address", "employer", "marital"],
    "health": ["diagnosis", "icd", "medication", "insurance", "note", "blood"],
    "internal": ["account", "credit", "risk", "comment"],
    "public": ["product", "category", "country", "total", "created", "status", "quantity", "support_email"],
}
LABEL_SHARE = [("personal", 0.30), ("health", 0.20), ("internal", 0.15), ("public", 0.35)]
SENSITIVE = ("personal", "health")


def make_schema(n_attrs, seed=1):
    """Return a list of attribute dicts: name, type, label, style."""
    rng = random.Random(seed)
    attrs, used = [], set()
    for k in range(n_attrs):
        x, acc = rng.random(), 0.0
        lab = LABEL_SHARE[-1][0]
        for l, s in LABEL_SHARE:
            acc += s
            if x < acc:
                lab = l
                break
        t = rng.choice(TYPE_WEIGHTS[lab])
        style = rng.choices(["clear", "abbrev", "opaque"], [0.45, 0.30, 0.25])[0]
        if style == "clear":
            base = rng.choice(TYPES[t][2])
        elif style == "abbrev":
            base = rng.choice(TYPES[t][3])
        else:
            base = f"c_{rng.randint(0, 9999):04d}"
        name, j = base, 1
        while name in used:
            j += 1
            name = f"{base}_{j}"
        used.add(name)
        attrs.append({"name": name, "type": t, "label": TYPES[t][0], "style": style})
    return attrs


def gen_rows(attrs, n_rows, seed=2):
    rng = random.Random(seed)
    cols = [a["name"] for a in attrs]
    rows = []
    for i in range(n_rows):
        rows.append([TYPES[a["type"]][1](rng, i) for a in attrs])
    return cols, rows


# ----------------------------------------------------------------------------
# Label discovery
# ----------------------------------------------------------------------------
NAME_KEYS = {
    "personal": ["ssn", "social", "email", "phone", "name", "birth", "dob", "address", "addr", "employer", "marital"],
    "health": ["diag", "dx", "icd", "medic", "insur", "note", "blood"],
}
RE_EMAIL = re.compile(r"^[\w.+-]+@[\w-]+\.[\w.]+$")
RE_SSN = re.compile(r"^\d{3}-\d{2}-\d{4}$")
RE_PHONE = re.compile(r"^\+?\d{1,2}-\d{3}-\d{3}-\d{4}$")
RE_ICD = re.compile(r"^[A-TV-Z]\d{2}\.\d$")
RE_ADDR = re.compile(r"^\d{1,5} \w+ (St|Ave|Rd|Ln|Dr|Blvd)$")
FIRST_L = {f.lower() for f in FIRST}
LAST_L = {l.lower() for l in LAST}
COND_L = {c.split()[0] for c in CONDITIONS}
DRUG_L = set(DRUGS)


def discover_label(name, sample):
    """Propose a label for one attribute from its name and a sample of values.

    Returns (label, reason). label is 'personal', 'health', 'nonsensitive' or 'unlabelled'.
    'nonsensitive' is only returned on value-profile evidence (numeric, or low-cardinality
    categorical). Everything else that is not detected is 'unlabelled' and falls under the
    default (most restrictive label) until a reviewer acts.
    """
    n = name.lower()
    for lab, keys in NAME_KEYS.items():
        if any(k in n for k in keys):
            return lab, "name"
    vals = [v for v in sample if v != ""]
    if not vals:
        return "unlabelled", "empty"
    m = len(vals)

    def frac(f):
        return sum(1 for v in vals if f(v)) / m

    if frac(lambda v: RE_EMAIL.match(v) is not None) >= 0.8 and len(set(vals)) > 10:
        return "personal", "value:email"
    if frac(lambda v: RE_SSN.match(v) is not None) >= 0.8:
        return "personal", "value:ssn"
    if frac(lambda v: RE_PHONE.match(v) is not None) >= 0.8:
        return "personal", "value:phone"
    if frac(lambda v: RE_ICD.match(v) is not None) >= 0.8:
        return "health", "value:icd"
    if frac(lambda v: RE_ADDR.match(v) is not None) >= 0.8:
        return "personal", "value:address"
    if frac(lambda v: (v.split(" ")[0].lower() in FIRST_L) and
            (v.split(" ")[-1].rstrip("0123456789").lower() in LAST_L)) >= 0.6:
        return "personal", "dict:person"
    if frac(lambda v: v.split(" ")[0].lower() in DRUG_L) >= 0.6:
        return "health", "dict:drug"
    if frac(lambda v: any(w in COND_L for w in re.findall(r"[a-z0-9]+", v.lower()))) >= 0.6:
        return "health", "dict:condition"
    # value profile evidence of non-sensitivity
    try:
        [float(v) for v in vals]
        return "nonsensitive", "profile:numeric"
    except ValueError:
        pass
    if len(set(vals)) <= 12:
        return "nonsensitive", "profile:low-cardinality"
    return "unlabelled", "no evidence"


def build_registry(attrs, rows_cols_rows, sample_n=50, default_label="health"):
    cols, rows = rows_cols_rows
    idx = {c: i for i, c in enumerate(cols)}
    reg = {}
    for a in attrs:
        sample = [r[idx[a["name"]]] for r in rows[:sample_n]]
        lab, why = discover_label(a["name"], sample)
        if lab == "nonsensitive":
            eff = "public"  # treated as the lowest label
        elif lab == "unlabelled":
            eff = default_label  # C4: most restrictive label
        else:
            eff = lab
        reg[a["name"]] = {"proposed": lab, "reason": why, "effective": eff}
    return reg


# ----------------------------------------------------------------------------
# Policy
# ----------------------------------------------------------------------------
LABEL_RANK = {"public": 0, "internal": 1, "personal": 2, "health": 3}
PURPOSES = {
    "support": {"public": ("permit", "pass"), "internal": ("permit", "pass"),
                "personal": ("permit", "mask"), "health": ("deny", None)},
    "analytics": {"public": ("permit", "pass"), "internal": ("permit", "pass"),
                  "personal": ("permit", "pseudonymise"), "health": ("deny", None)},
    "clinical": {"public": ("permit", "pass"), "internal": ("deny", None),
                 "personal": ("permit", "pass"), "health": ("permit", "pass")},
}


def base_rules(policy_error=False):
    rules = []
    for p, m in PURPOSES.items():
        for lab, (dec, tr) in m.items():
            rules.append({"subject": "*", "purpose": p, "label": lab, "env": "*", "decision": dec, "transform": tr})
    if policy_error:  # a specification error: analytics may see health data in the clear
        rules = [r for r in rules if not (r["purpose"] == "analytics" and r["label"] == "health")]
        rules.append({"subject": "*", "purpose": "analytics", "label": "health", "env": "*",
                      "decision": "permit", "transform": "pass"})
    return rules


def padded_rules(n_total, policy_error=False):
    rules = base_rules(policy_error)
    rng = random.Random(7)
    i = 0
    while len(rules) < n_total:
        i += 1
        rules.append({"subject": f"svc-{rng.randint(0, 10**6)}", "purpose": rng.choice(list(PURPOSES)),
                      "label": rng.choice(list(LABEL_RANK)), "env": rng.choice(["prod", "stage", "*"]),
                      "decision": rng.choice(["permit", "deny"]), "transform": rng.choice(["pass", "mask", None])})
    return rules


def decide(rules, subject, purpose, label, env):
    """Linear-scan evaluation, deny takes precedence, default deny."""
    permit = None
    for r in rules:
        if (r["subject"] == "*" or r["subject"] == subject) and r["purpose"] == purpose and \
                r["label"] == label and (r["env"] == "*" or r["env"] == env):
            if r["decision"] == "deny":
                return ("deny", None)
            if permit is None:
                permit = ("permit", r["transform"])
    return permit if permit else ("deny", None)


def intended_action(purpose, label):
    return PURPOSES[purpose][label]


# ----------------------------------------------------------------------------
# Transformations, tokens, fingerprints
# ----------------------------------------------------------------------------
KEY = b"prototype-key-not-for-production"
FP_KEY = b"fingerprint-key-not-for-production"


def mask(v):
    out = []
    for w in str(v).split(" "):
        out.append(w[:1] + "***" if len(w) > 1 else "*")
    return " ".join(out)


def _kb(key, data, size):
    return hashlib.blake2b(data, key=key, digest_size=size).hexdigest()


def pseudonymise(v):
    return "P-" + _kb(KEY, str(v).encode(), 5)


def apply_transform(tr, v):
    if tr == "pass":
        return v
    if tr == "mask":
        return mask(v)
    if tr == "pseudonymise":
        return pseudonymise(v)
    return None


def norm(s):
    return re.sub(r"[\s\-_.,;:()\"']", "", str(s).lower())


def fingerprint_norm(n):
    return _kb(FP_KEY, n.encode(), 8)


def fingerprint(v):
    return fingerprint_norm(norm(v))


def make_token(sub, aud="gateway", scope="customers:read", ttl=3600, tenant="t1"):
    body = base64.urlsafe_b64encode(json.dumps({"sub": sub, "aud": aud, "scope": scope, "tenant": tenant,
                                                "exp": time.time() + ttl}).encode()).decode()
    sig = hmac.new(KEY, body.encode(), hashlib.sha256).hexdigest()
    return body + "." + sig


def validate_token(tok, aud="gateway", need_scope=None):
    try:
        body, sig = tok.split(".")
        if not hmac.compare_digest(sig, hmac.new(KEY, body.encode(), hashlib.sha256).hexdigest()):
            return None
        c = json.loads(base64.urlsafe_b64decode(body.encode()))
        if c["exp"] < time.time() or c["aud"] != aud:
            return None
        if need_scope and need_scope not in c["scope"].split():
            return None
        return c
    except Exception:
        return None


# ----------------------------------------------------------------------------
# Audit ledger
# ----------------------------------------------------------------------------
class Ledger:
    def __init__(self, path):
        self.path, self.q, self.prev = path, queue.Queue(), "0" * 64
        open(path, "w").close()
        self.t = threading.Thread(target=self._run, daemon=True)
        self.t.start()

    def log(self, event):
        self.q.put(event)

    def _run(self):
        with open(self.path, "a") as f:
            while True:
                ev = self.q.get()
                ev["prev"] = self.prev
                s = json.dumps(ev, sort_keys=True)
                self.prev = hashlib.sha256(s.encode()).hexdigest()
                f.write(json.dumps({"event": ev, "hash": self.prev}) + "\n")
                f.flush()


def verify_chain(path):
    prev = "0" * 64
    with open(path) as f:
        for i, line in enumerate(f):
            rec = json.loads(line)
            ev = rec["event"]
            if ev["prev"] != prev:
                return i
            h = hashlib.sha256(json.dumps(ev, sort_keys=True).encode()).hexdigest()
            if h != rec["hash"]:
                return i
            prev = h
    return -1


# ----------------------------------------------------------------------------
# HTTP plumbing (MCP-shaped JSON-RPC subset)
# ----------------------------------------------------------------------------
class _Quiet(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    disable_nagle_algorithm = True

    def log_message(self, *a):
        pass

    def _send(self, code, obj):
        b = json.dumps(obj).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(b)))
        self.end_headers()
        self.wfile.write(b)

    def _body(self):
        n = int(self.headers.get("Content-Length", 0))
        return json.loads(self.rfile.read(n)) if n else {}


class Client:
    """Per-thread persistent HTTP connection."""

    def __init__(self, port, timeout=5.0):
        self.port, self.timeout = port, timeout
        self.local = threading.local()

    def post(self, path, obj, headers=None):
        c = getattr(self.local, "c", None)
        if c is None:
            c = self.local.c = http.client.HTTPConnection("127.0.0.1", self.port, timeout=self.timeout)
            c.connect()
            import socket
            c.sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        h = {"Content-Type": "application/json"}
        h.update(headers or {})
        try:
            c.request("POST", path, json.dumps(obj), h)
            r = c.getresponse()
            data = r.read()
        except Exception:
            self.local.c = None
            raise
        return r.status, json.loads(data)


def rpc(name, args, rid=1):
    return {"jsonrpc": "2.0", "id": rid, "method": "tools/call", "params": {"name": name, "arguments": args}}


# ----------------------------------------------------------------------------
# Services
# ----------------------------------------------------------------------------
def serve_data(port, n_attrs, n_rows, schema_seed=1, data_seed=2, subset=120, subset_seed=5):
    full = make_schema(n_attrs, schema_seed)
    rng = random.Random(subset_seed)
    attrs = rng.sample(full, subset) if subset < len(full) else full
    cols, rows = gen_rows(attrs, n_rows, data_seed)

    class H(_Quiet):
        def do_POST(self):
            req = self._body()
            args = req["params"]["arguments"]
            if self.path == "/mcp_auth":  # C1: server-level OAuth scope check only
                tok = self.headers.get("Authorization", "").replace("Bearer ", "")
                if validate_token(tok, aud="gateway", need_scope="customers:read") is None:
                    return self._send(401, {"error": "unauthorized"})
            off, lim = int(args.get("offset", 0)), int(args.get("limit", 20))
            part = rows[off:off + lim]
            self._send(200, {"jsonrpc": "2.0", "id": req.get("id"), "result": {"columns": cols, "rows": part}})

    ThreadingHTTPServer.daemon_threads = True
    ThreadingHTTPServer.request_queue_size = 128
    ThreadingHTTPServer(("127.0.0.1", port), H).serve_forever()


def serve_pdp(port, n_rules, policy_error=False):
    state = {"rules": padded_rules(n_rules, policy_error), "fault": False}

    class H(_Quiet):
        def do_POST(self):
            req = self._body()
            if self.path == "/fault":
                state["fault"] = bool(req.get("on"))
                return self._send(200, {"ok": True})
            if self.path == "/rules":
                state["rules"] = padded_rules(int(req["n"]), bool(req.get("policy_error")))
                return self._send(200, {"ok": True, "n": len(state["rules"])})
            if state["fault"]:
                time.sleep(0.25)
                return self._send(503, {"error": "unavailable"})
            out = {}
            for lab in req["labels"]:
                out[lab] = decide(state["rules"], req["subject"], req["purpose"], lab, req.get("env", "prod"))
            self._send(200, {"decisions": out, "policy_version": 1})

    ThreadingHTTPServer.daemon_threads = True
    ThreadingHTTPServer.request_queue_size = 128
    ThreadingHTTPServer(("127.0.0.1", port), H).serve_forever()


def serve_gateway(port, data_port, pdp_port, registry_path, ledger_path):
    registry = json.load(open(registry_path))
    LABELS = {
        "effective": {k: v["effective"] for k, v in registry.items()},
        "nodefault": {k: ("public" if v["proposed"] in ("nonsensitive", "unlabelled") else v["proposed"])
                      for k, v in registry.items()},
        "truth": {k: v["truth"] for k, v in registry.items()},
    }
    state = {"cache": True, "ttl": 60.0, "fail": "closed", "regulated": ["personal", "health"],
             "lab_mode": "effective"}
    cache = {}
    cache_lock = threading.Lock()
    data = Client(data_port)
    pdp = Client(pdp_port, timeout=0.2)
    ledger = Ledger(ledger_path)
    registered = {"svc-support": ["support"], "svc-analytics": ["analytics"], "svc-clinical": ["clinical"]}

    def get_decisions(subject, purpose, needed):
        out, miss = {}, []
        now = time.time()
        if state["cache"]:
            with cache_lock:
                for lab in needed:
                    e = cache.get((subject, purpose, lab, 1))
                    if e and e[1] > now:
                        out[lab] = e[0]
                    else:
                        miss.append(lab)
        else:
            miss = list(needed)
        if miss:
            try:
                st, r = pdp.post("/decide", {"subject": subject, "purpose": purpose, "labels": miss, "env": "prod"})
                if st != 200:
                    raise RuntimeError("pdp")
                with cache_lock:
                    for lab, d in r["decisions"].items():
                        out[lab] = tuple(d)
                        cache[(subject, purpose, lab, 1)] = (tuple(d), now + state["ttl"])
            except Exception:
                # PDP unavailable: fail closed for regulated labels; stale cache allowed otherwise
                for lab in miss:
                    e = cache.get((subject, purpose, lab, 1))
                    if state["fail"] == "cached" and lab not in state["regulated"] and e:
                        out[lab] = e[0]
                    else:
                        out[lab] = ("deny", None)
                        out.setdefault("_failclosed", True)
        return out

    class H(_Quiet):
        def do_POST(self):
            if self.path == "/config":
                b = self._body()
                clear = b.pop("clear_cache", False)
                state.update(b)
                if clear:
                    cache.clear()
                return self._send(200, {"ok": True})
            mode = self.headers.get("X-Mode", "full")
            req = self._body()
            t0 = time.perf_counter()
            tok = self.headers.get("Authorization", "").replace("Bearer ", "")
            claims = validate_token(tok, aud="gateway")                       # step 1
            if claims is None:
                return self._send(401, {"error": "unauthorized"})
            purpose = self.headers.get("X-Purpose", "")
            if purpose not in registered.get(claims["sub"], []):               # step 2
                ledger.log({"t": time.time(), "sub": claims["sub"], "purpose": purpose, "decision": "deny-purpose"})
                return self._send(403, {"error": "purpose"})
            t1 = time.perf_counter()
            st, raw = data.post("/mcp", req)                                   # step 3
            res = raw["result"]
            cols, rows = res["columns"], res["rows"]
            t2 = time.perf_counter()
            labels = LABELS[state["lab_mode"]]
            labs = [labels.get(c, "health") for c in cols]                     # step 4a: registry (default restrictive)
            dec = get_decisions(claims["sub"], purpose, sorted(set(labs)))     # step 4b: PDP
            failclosed = dec.pop("_failclosed", False)
            t3 = time.perf_counter()
            keep, pkg_cols, ops = [], [], []
            for j, (c, lab) in enumerate(zip(cols, labs)):
                d, tr = dec.get(lab, ("deny", None))
                if d == "deny":
                    ops.append((j, None))
                elif mode == "abac":       # C2: permit/deny only, permitted attributes delivered as stored
                    ops.append((j, "pass"))
                    keep.append(j); pkg_cols.append(c)
                else:
                    ops.append((j, tr))
                    keep.append(j); pkg_cols.append(c)
            opmap = dict(ops)
            out_rows = []
            fps = {} if mode == "full" else None
            tracked = {"personal", "health"}
            delivered = set()
            for r in rows:                                                      # step 5
                o = []
                for j in keep:
                    tr = opmap.get(j)
                    o.append(apply_transform(tr, r[j]) if mode == "full" else r[j])
                    if mode == "full" and tr == "pass":
                        delivered.add(norm(r[j]))
                out_rows.append(o)
                if fps is not None:
                    for j, tr in ops:
                        if labs[j] in tracked and tr != "pass":
                            n = norm(r[j])
                            if n not in fps:
                                fps[n] = len(TOK.findall(str(r[j])))
            manifest = None
            if mode == "full":
                # collision exclusion: a value that was delivered in the clear is not a withheld value
                final = {fingerprint_norm(n): k for n, k in fps.items() if n not in delivered}
                manifest = {"attributes": {cols[j]: {"label": labs[j], "transform": tr}
                                            for j, tr in ops if tr is not None},
                            "fingerprints": sorted(final), "lengths": sorted(set(final.values())),
                            "policy_version": 1}
            t4 = time.perf_counter()
            ledger.log({"t": time.time(), "sub": claims["sub"], "purpose": purpose, "mode": mode,
                        "n_attr": len(cols), "n_kept": len(keep), "failclosed": failclosed})
            resp = {"jsonrpc": "2.0", "id": req.get("id"),
                    "result": {"columns": pkg_cols, "rows": out_rows},
                    "manifest": manifest, "timings": {"auth": t1 - t0, "data": t2 - t1,
                                                      "pdp": t3 - t2, "xform": t4 - t3},
                    "failclosed": failclosed}
            self._send(200, resp)

    ThreadingHTTPServer.daemon_threads = True
    ThreadingHTTPServer.request_queue_size = 128
    ThreadingHTTPServer(("127.0.0.1", port), H).serve_forever()


# ----------------------------------------------------------------------------
# Response enforcement point and a pattern-only baseline
# ----------------------------------------------------------------------------
TOK = re.compile(r"[^\s,;:()\"']+")


def candidates(text, lengths):
    words = TOK.findall(text)
    seen = set()
    for n in lengths:
        for i in range(len(words) - n + 1):
            seen.add(norm("".join(words[i:i + n])))
    return seen


def rep_check(response_text, manifest):
    """Return (hit, matched_count). Checks for fingerprinted withheld/transformed values.
    Only n-gram lengths that occur among the fingerprinted values are generated."""
    fps = set(manifest["fingerprints"])
    n = 0
    for cand in candidates(response_text, manifest.get("lengths") or [1]):
        if len(cand) >= 4 and fingerprint_norm(cand) in fps:
            n += 1
    return n > 0, n


DLP_PATTERNS = [re.compile(p) for p in [
    r"\b\d{3}-\d{2}-\d{4}\b",                       # SSN
    r"\b[\w.+-]+@[\w-]+\.[\w.]+\b",                 # e-mail
    r"\+?\d{1,2}-\d{3}-\d{3}-\d{4}\b",              # phone
    r"\b[A-TV-Z]\d{2}\.\d\b",                       # ICD-10-like code
    r"\b\d{4}-\d{2}-\d{2}\b",                       # ISO date (possible birth date)
]]


def dlp_check(text):
    return any(p.search(text) for p in DLP_PATTERNS)


def dlp_check_nodate(text):
    return any(p.search(text) for p in DLP_PATTERNS[:-1])
