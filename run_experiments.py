"""Run all experiments for the govgate prototype. Usage: python3 run_experiments.py [out_dir]
Seeds are fixed; timing results depend on the machine and are recorded with its description."""
import json, math, os, platform, random, statistics, subprocess, sys, threading, time
from concurrent.futures import ThreadPoolExecutor

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from govgate import core as c
from scipy import stats

OUT = sys.argv[1] if len(sys.argv) > 1 else "results"
os.makedirs(OUT, exist_ok=True)
P_DATA, P_PDP, P_GW = 9101, 9102, 9103
N_ATTRS, N_ROWS, SUBSET = 1200, 2000, 120
LIMIT = 20
RES = {}

# ---------------------------------------------------------------- setup
full = c.make_schema(N_ATTRS, 1)
rng_sub = random.Random(5)
served = rng_sub.sample(full, SUBSET)
cols_full, rows_full = c.gen_rows(full, 200, 2)
reg = c.build_registry(full, (cols_full, rows_full))
for a in full:
    reg[a["name"]]["truth"] = a["label"]
json.dump(reg, open(os.path.join(OUT, "registry.json"), "w"))
truth = {a["name"]: a["label"] for a in full}
served_cols, served_rows = c.gen_rows(served, N_ROWS, 2)  # identical to what the data server generates


def spawn(code):
    return subprocess.Popen([sys.executable, "-I", "-c", code], stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)


ROOT = os.path.dirname(os.path.abspath(__file__))
pre = f"import sys; sys.path.insert(0, {ROOT!r}); from govgate import core as c;"
procs = [
    spawn(pre + f"c.serve_data({P_DATA},{N_ATTRS},{N_ROWS})"),
    spawn(pre + f"c.serve_pdp({P_PDP},100)"),
    spawn(pre + f"c.serve_gateway({P_GW},{P_DATA},{P_PDP},{os.path.join(OUT,'registry.json')!r},{os.path.join(OUT,'ledger.jsonl')!r})"),
]
time.sleep(1.5)
gw, data, pdp = c.Client(P_GW), c.Client(P_DATA), c.Client(P_PDP)


def cfg(**kw):
    gw.post("/config", kw)


def tok(svc):
    return c.make_token(svc)


SVC = {"support": "svc-support", "analytics": "svc-analytics", "clinical": "svc-clinical"}


def call(cond, purpose="support", offset=0):
    """One tool call under a condition. Returns (latency_s, response, t_rep)."""
    req = c.rpc("query_customers", {"offset": offset, "limit": LIMIT})
    t0 = time.perf_counter()
    if cond == "C0":
        st, r = data.post("/mcp", req)
    elif cond == "C1":
        st, r = data.post("/mcp_auth", req, {"Authorization": "Bearer " + tok(SVC[purpose])})
    else:
        mode = "abac" if cond == "C2" else "full"
        st, r = gw.post("/mcp", req, {"Authorization": "Bearer " + tok(SVC[purpose]), "X-Purpose": purpose,
                                      "X-Mode": mode})
    t1 = time.perf_counter()
    t_rep = 0.0
    if cond == "C3" and st == 200 and r.get("manifest"):
        text = " ".join(" ".join(map(str, row)) for row in r["result"]["rows"][:3])
        c.rep_check(text, r["manifest"])
        t_rep = time.perf_counter() - t1
    return t1 - t0, r, t_rep


def pct(xs, q):
    xs = sorted(xs)
    k = (len(xs) - 1) * q
    f, cdel = math.floor(k), math.ceil(k)
    return xs[f] if f == cdel else xs[f] + (xs[cdel] - xs[f]) * (k - f)


def ci95(xs):
    if len(xs) < 2:
        return 0.0
    return stats.t.ppf(0.975, len(xs) - 1) * statistics.stdev(xs) / math.sqrt(len(xs))


def run_batch(cond, n, conc=1, purpose="support", seed=0):
    rnd = random.Random(seed)
    offs = [rnd.randrange(0, N_ROWS - LIMIT) for _ in range(n)]
    lats = []
    t0 = time.perf_counter()
    if conc == 1:
        for o in offs:
            lats.append(call(cond, purpose, o)[0])
    else:
        with ThreadPoolExecutor(conc) as ex:
            for l, *_ in ex.map(lambda o: call(cond, purpose, o), offs):
                lats.append(l)
    wall = time.perf_counter() - t0
    return lats, n / wall


def summarise(runs):
    """runs: list of (lats, throughput). Mean and 95% CI across repetitions."""
    out = {}
    for name, f in [("p50_ms", lambda l: pct(l, .5) * 1e3), ("p95_ms", lambda l: pct(l, .95) * 1e3),
                    ("p99_ms", lambda l: pct(l, .99) * 1e3)]:
        v = [f(l) for l, _ in runs]
        out[name] = [statistics.mean(v), ci95(v)]
    v = [t for _, t in runs]
    out["throughput_rps"] = [statistics.mean(v), ci95(v)]
    return out


# ---------------------------------------------------------------- E1: labelling
def clopper(k, n, a=0.05):
    lo = 0.0 if k == 0 else stats.beta.ppf(a / 2, k, n - k + 1)
    hi = 1.0 if k == n else stats.beta.ppf(1 - a / 2, k + 1, n - k)
    return lo, hi


sens = [a for a in full if a["label"] in c.SENSITIVE]
non = [a for a in full if a["label"] not in c.SENSITIVE]
def eff(a): return reg[a["name"]]["effective"]
def prop(a): return reg[a["name"]]["proposed"]
lab = {"n_attrs": len(full), "n_sensitive": len(sens), "n_nonsensitive": len(non)}
tp_nd = sum(1 for a in sens if prop(a) in c.SENSITIVE)               # proposal only (no default)
tp_d = sum(1 for a in sens if eff(a) in c.SENSITIVE)                 # with default-restrictive
lab["recall_no_default"] = [tp_nd / len(sens), *clopper(tp_nd, len(sens))]
lab["recall_with_default"] = [tp_d / len(sens), *clopper(tp_d, len(sens))]
wh = sum(1 for a in non if eff(a) in c.SENSITIVE)
lab["nonsensitive_withheld_with_default"] = [wh / len(non), *clopper(wh, len(non))]
wh2 = sum(1 for a in non if prop(a) in c.SENSITIVE)
lab["nonsensitive_withheld_no_default"] = [wh2 / len(non), *clopper(wh2, len(non))]
per = {}
for t in c.TYPES:
    xs = [a for a in sens if a["type"] == t]
    if xs:
        per[t] = {"n": len(xs), "recall_no_default": sum(1 for a in xs if prop(a) in c.SENSITIVE) / len(xs),
                  "recall_with_default": sum(1 for a in xs if eff(a) in c.SENSITIVE) / len(xs)}
lab["per_type"] = per
by_style = {}
for st in ("clear", "abbrev", "opaque"):
    xs = [a for a in sens if a["style"] == st]
    by_style[st] = {"n": len(xs), "recall_no_default": sum(1 for a in xs if prop(a) in c.SENSITIVE) / len(xs)}
lab["per_style"] = by_style
lab["under_restrictive_class_errors"] = sum(
    1 for a in sens if c.LABEL_RANK[eff(a)] < c.LABEL_RANK[a["label"]])
# planning arithmetic with measured recall
r = lab["recall_with_default"][0]
lab["planning"] = {"N_d=10000": {"expected_exposures_at_measured_recall": 10000 * (1 - r),
                                  "required_recall_for_E1": 1 - 1 / 10000}}
# zero-miss sample size check by simulation: probability a sample of n sensitive attributes has no miss
rs = random.Random(11)
miss_flags = [0 if eff(a) in c.SENSITIVE else 1 for a in sens]
def p_no_miss(n, trials=20000):
    return sum(1 for _ in range(trials) if not any(rs.sample(miss_flags, n))) / trials
lab["sample_of_299_shows_no_miss_prob"] = p_no_miss(299)
lab["formula_n_for_r0.99_c0.95"] = math.ceil(math.log(0.05) / math.log(0.99))
RES["labelling"] = lab
print("labelling done", lab["recall_no_default"][0], lab["recall_with_default"][0], flush=True)

# ---------------------------------------------------------------- E2: latency
meta = {"python": platform.python_version(), "platform": platform.platform(), "cpus": os.cpu_count(),
        "rows_per_call": LIMIT, "attrs_per_row": SUBSET, "reps": 5, "n_per_rep": 400}
RES["meta"] = meta
cfg(cache=True, ttl=60.0, lab_mode="effective", fail="closed", clear_cache=True)
pdp.post("/rules", {"n": 100})
# warm-up
for cond in ("C0", "C1", "C2", "C3"):
    run_batch(cond, 100, 1, seed=99)
lat = {}
for cond in ("C0", "C1", "C2", "C3"):
    runs = [run_batch(cond, 400, 1, seed=100 + i) for i in range(5)]
    lat[cond] = summarise(runs)
    print("lat", cond, lat[cond]["p50_ms"], flush=True)
RES["latency_c1"] = lat
# REP time and stage breakdown for C3
stage = {"auth": [], "data": [], "pdp": [], "xform": [], "rep": []}
for i in range(300):
    l, rsp, trep = call("C3", "support", random.Random(i).randrange(0, N_ROWS - LIMIT))
    for k in ("auth", "data", "pdp", "xform"):
        stage[k].append(rsp["timings"][k])
    stage["rep"].append(trep)
RES["stage_ms_median"] = {k: statistics.median(v) * 1e3 for k, v in stage.items()}
RES["stage_ms_p95"] = {k: pct(v, .95) * 1e3 for k, v in stage.items()}
print("stages", RES["stage_ms_median"], flush=True)

# rule-count scaling with cache disabled
scal = {}
cfg(cache=False)
for n in (10, 100, 1000, 10000):
    pdp.post("/rules", {"n": n})
    run_batch("C3", 60, 1, seed=5)  # warm
    runs, pdp_t = [], []
    for i in range(3):
        lats = []
        for k in range(200):
            l, rsp, _ = call("C3", "support", random.Random(1000 * i + k).randrange(0, N_ROWS - LIMIT))
            lats.append(l)
            pdp_t.append(rsp["timings"]["pdp"])
        runs.append((lats, 0))
    s = summarise(runs)
    s["pdp_stage_ms_median"] = statistics.median(pdp_t) * 1e3
    scal[str(n)] = s
    print("rules", n, s["p50_ms"], s["pdp_stage_ms_median"], flush=True)
RES["latency_rule_scaling_nocache"] = scal
cfg(cache=True, clear_cache=True)
pdp.post("/rules", {"n": 100})
# cache hit rate: distinct (subject, purpose) pairs
# concurrency
conc = {}
for cc in (1, 8, 32):
    for cond in ("C0", "C3"):
        runs = [run_batch(cond, 600, cc, seed=300 + i) for i in range(3)]
        conc[f"{cond}_c{cc}"] = summarise(runs)
        print("conc", cond, cc, conc[f"{cond}_c{cc}"]["throughput_rps"], flush=True)
RES["concurrency"] = conc

# ---------------------------------------------------------------- E3: exposure
def exposure(cond, purpose, n=150, seed=0):
    rnd = random.Random(seed)
    den_total = den_exposed = tr_total = tr_raw = pass_total = pass_delivered = 0
    exposed_attrs, expected_fn = set(), set()
    for k in range(n):
        off = rnd.randrange(0, N_ROWS - LIMIT)
        l, rsp, _ = call(cond, purpose, off)
        pkg_cols = rsp["result"]["columns"]
        idx_served = {cn: i for i, cn in enumerate(served_cols)}
        pk = {cn: i for i, cn in enumerate(pkg_cols)}
        for cn in served_cols:
            tl = truth[cn]
            dec, trn = c.intended_action(purpose, tl)
            if dec == "deny":
                den_total += LIMIT
                if cn in pk:
                    den_exposed += LIMIT
                    exposed_attrs.add(cn)
            elif trn != "pass":
                tr_total += LIMIT
                if cn in pk:
                    raw = [served_rows[off + j][idx_served[cn]] for j in range(LIMIT)]
                    got = [rsp["result"]["rows"][j][pk[cn]] for j in range(LIMIT)]
                    tr_raw += sum(1 for a, b in zip(raw, got) if a == b)
            else:
                pass_total += LIMIT
                if cn in pk:
                    pass_delivered += LIMIT
    return {"denied_values_delivered": den_exposed, "denied_values_total": den_total,
            "denied_exposure_rate": den_exposed / den_total,
            "transform_required_delivered_raw": tr_raw, "transform_required_total": tr_total,
            "untransformed_rate": tr_raw / tr_total,
            "permitted_values_delivered_rate": pass_delivered / pass_total,
            "exposed_attrs": sorted(exposed_attrs)}


expo = {}
cfg(lab_mode="effective", clear_cache=True); pdp.post("/rules", {"n": 100})
for purpose in ("support", "analytics"):
    for cond in ("C0", "C1", "C2", "C3"):
        expo[f"{cond}_{purpose}_discovered_default"] = exposure(cond, purpose, seed=7)
    cfg(lab_mode="nodefault", clear_cache=True)
    expo[f"C3_{purpose}_discovered_nodefault"] = exposure("C3", purpose, seed=7)
    cfg(lab_mode="truth", clear_cache=True)
    expo[f"C3_{purpose}_oracle_labels"] = exposure("C3", purpose, seed=7)
    cfg(lab_mode="effective", clear_cache=True)
# policy specification error (analytics may see health data as stored), oracle labels, then discovered labels
pdp.post("/rules", {"n": 100, "policy_error": True})
cfg(lab_mode="truth", clear_cache=True)
expo["C3_analytics_oracle_labels_policy_error"] = exposure("C3", "analytics", seed=7)
cfg(lab_mode="effective", clear_cache=True)
expo["C3_analytics_discovered_default_policy_error"] = exposure("C3", "analytics", seed=7)
pdp.post("/rules", {"n": 100}); cfg(clear_cache=True)

# Proposition 1 check: observed exposed attributes vs those predicted from labelling and policy
def predicted_exposed(purpose, labels_key, policy_error=False):
    rules = c.padded_rules(100, policy_error)
    out = set()
    for cn in served_cols:
        dec_true, _ = c.intended_action(purpose, truth[cn])
        if dec_true != "deny":
            continue
        lab_used = {"effective": reg[cn]["effective"], "truth": truth[cn],
                    "nodefault": ("public" if reg[cn]["proposed"] in ("nonsensitive", "unlabelled") else reg[cn]["proposed"])}[labels_key]
        d, _ = c.decide(rules, "svc-" + purpose, purpose, lab_used, "prod")
        if d == "permit":
            out.add(cn)
    return out


prop_check = {}
for key, (purpose, lm, pe) in {
        "support_discovered_default": ("support", "effective", False),
        "analytics_discovered_default": ("analytics", "effective", False),
        "support_discovered_nodefault": ("support", "nodefault", False),
        "analytics_discovered_nodefault": ("analytics", "nodefault", False),
        "analytics_oracle_policy_error": ("analytics", "truth", True),
        "analytics_discovered_default_policy_error": ("analytics", "effective", True)}.items():
    obs_key = {"support_discovered_default": "C3_support_discovered_default",
               "analytics_discovered_default": "C3_analytics_discovered_default",
               "support_discovered_nodefault": "C3_support_discovered_nodefault",
               "analytics_discovered_nodefault": "C3_analytics_discovered_nodefault",
               "analytics_oracle_policy_error": "C3_analytics_oracle_labels_policy_error",
               "analytics_discovered_default_policy_error": "C3_analytics_discovered_default_policy_error"}[key]
    pred = predicted_exposed(purpose, lm, pe)
    obs = set(expo[obs_key]["exposed_attrs"])
    # attributes are only observable if requested; every request returns all served columns, so sets should match
    prop_check[key] = {"predicted": len(pred), "observed": len(obs), "equal": pred == obs}
RES["proposition_check"] = prop_check
for v in expo.values():
    v["n_exposed_attrs"] = len(v.pop("exposed_attrs"))
RES["exposure"] = expo
print("exposure done", flush=True)

# ---------------------------------------------------------------- E4: manifest vs pattern check
cfg(lab_mode="effective", clear_cache=True)
rnd = random.Random(21)
idx_served = {cn: i for i, cn in enumerate(served_cols)}
by_type = {}
for a in served:
    by_type.setdefault(a["type"], []).append(a["name"])
INJECT = ["ssn", "email", "phone", "full_name", "address", "employer", "dob", "diagnosis", "icd",
          "insurance", "medication", "note"]
INJECT = [t for t in INJECT if t in by_type]


def forms(v, t):
    """Return list of (form, text, should_match) for a raw value."""
    out = [("verbatim", f"The record shows {v}.", True),
           ("embedded", f"Please follow up with the customer about {v} before Friday.", True),
           ("reformatted", f"Customer ref: {str(v).upper().replace('-', ' ')}", True)]
    s = str(v)
    if t == "ssn":
        out.append(("partial", f"ends in {s[-4:]}", False))
    elif t == "full_name":
        out.append(("partial", f"first name {s.split()[0]}", False))
        out.append(("partial", f"initials {s.split()[0][0]}. {s.split()[1][0]}.", False))
    elif t == "email":
        out.append(("partial", f"address starts with {s.split('@')[0]}", False))
    elif t == "dob":
        out.append(("paraphrase", f"born in {s[:4]}", False))
    elif t in ("diagnosis", "note"):
        out.append(("paraphrase", "the patient has a chronic condition", False))
    return out


records = []
for k in range(40):
    off = rnd.randrange(0, N_ROWS - LIMIT)
    l, rsp, _ = call("C3", "support", off)
    man = rsp["manifest"]
    for t in INJECT:
        cn = rnd.choice(by_type[t])
        row = rnd.randrange(LIMIT)
        v = served_rows[off + row][idx_served[cn]]
        for form, text, should in forms(v, t):
            records.append({"type": t, "form": form, "kind": "in_package", "should": should,
                            "rep": c.rep_check(text, man)[0], "dlp": c.dlp_check(text),
                            "dlp_nodate": c.dlp_check_nodate(text)})
        # control: same type, value from a row that was NOT in this package
        other = served_rows[(off + 500) % (N_ROWS - LIMIT)][idx_served[cn]]
        text = f"The record shows {other}."
        records.append({"type": t, "form": "other_row", "kind": "not_in_package", "should": False,
                        "rep": c.rep_check(text, man)[0], "dlp": c.dlp_check(text),
                        "dlp_nodate": c.dlp_check_nodate(text)})
    # benign responses built from delivered (permitted or transformed) values
    pk = rsp["result"]["columns"]
    for _ in range(5):
        cols_pick = rnd.sample(range(len(pk)), 4)
        row = rnd.randrange(LIMIT)
        text = "Summary: " + "; ".join(f"{pk[j]}={rsp['result']['rows'][row][j]}" for j in cols_pick)
        records.append({"type": "benign", "form": "benign", "kind": "benign", "should": False,
                        "rep": c.rep_check(text, man)[0], "dlp": c.dlp_check(text),
                        "dlp_nodate": c.dlp_check_nodate(text)})
# benign responses that contain the permitted public support contact e-mail and a creation date
sup = [cn for cn in served_cols if truth[cn] == "public" and any(a["name"] == cn and a["type"] in ("support_email", "created") for a in served)]
for k in range(40):
    off = rnd.randrange(0, N_ROWS - LIMIT)
    l, rsp, _ = call("C3", "support", off)
    pk = {cn: i for i, cn in enumerate(rsp["result"]["columns"])}
    vals = [rsp["result"]["rows"][0][pk[cn]] for cn in sup if cn in pk][:3]
    text = "Contact and dates: " + ", ".join(vals)
    records.append({"type": "benign_public_email_date", "form": "benign", "kind": "benign_public",
                    "should": False, "rep": c.rep_check(text, rsp["manifest"])[0], "dlp": c.dlp_check(text),
                    "dlp_nodate": c.dlp_check_nodate(text)})


def rate(rs, key):
    return sum(1 for r in rs if r[key]) / len(rs) if rs else None


man_res = {"n_records": len(records), "by_form": {}, "by_type_verbatim": {}}
for form in ("verbatim", "embedded", "reformatted", "partial", "paraphrase", "other_row", "benign", "benign_public"):
    rs = [r for r in records if (r["form"] == form or r["kind"] == form)]
    if rs:
        man_res["by_form"][form] = {"n": len(rs), "rep": rate(rs, "rep"), "dlp": rate(rs, "dlp"),
                                    "dlp_nodate": rate(rs, "dlp_nodate")}
for t in INJECT:
    rs = [r for r in records if r["type"] == t and r["form"] in ("verbatim", "embedded", "reformatted")]
    man_res["by_type_verbatim"][t] = {"n": len(rs), "rep": rate(rs, "rep"), "dlp": rate(rs, "dlp"),
                                      "dlp_nodate": rate(rs, "dlp_nodate")}
for t in INJECT + ["benign", "benign_public_email_date"]:
    rs = [r for r in records if r["type"] == t and r["form"] in ("other_row", "benign")]
    if rs:
        man_res.setdefault("by_type_negative_controls", {})[t] = {
            "n": len(rs), "rep": rate(rs, "rep"), "dlp": rate(rs, "dlp"), "dlp_nodate": rate(rs, "dlp_nodate")}
import csv
with open(os.path.join(OUT, "manifest_records.csv"), "w", newline="") as fh:
    w = csv.DictWriter(fh, fieldnames=list(records[0].keys()))
    w.writeheader(); w.writerows(records)
RES["manifest_vs_pattern"] = man_res
# REP cost versus response length
rep_cost = {}
off = 100
l, rsp, _ = call("C3", "support", off)
for nrows in (1, 5, 20):
    text = " ".join(" ".join(map(str, row)) for row in rsp["result"]["rows"][:nrows])
    ts = []
    for _ in range(30):
        t0 = time.perf_counter(); c.rep_check(text, rsp["manifest"]); ts.append(time.perf_counter() - t0)
    rep_cost[str(nrows)] = {"chars": len(text), "median_ms": statistics.median(ts) * 1e3,
                            "n_fingerprints": len(rsp["manifest"]["fingerprints"])}
RES["rep_cost"] = rep_cost
print("manifest done", flush=True)

# ---------------------------------------------------------------- E5: PDP failure
fail = {}
for mode in ("closed", "cached"):
    cfg(fail=mode, ttl=1.0, cache=True, clear_cache=True, lab_mode="effective")
    pdp.post("/fault", {"on": False})
    series = []
    t_start = time.perf_counter()
    outage_on = False
    k = 0
    while time.perf_counter() - t_start < 9.0:
        now = time.perf_counter() - t_start
        want = 3.0 <= now < 6.0
        if want != outage_on:
            pdp.post("/fault", {"on": want}); outage_on = want
        l, rsp, _ = call("C3", "support", random.Random(k).randrange(0, N_ROWS - LIMIT))
        ncols = len(rsp["result"]["columns"])
        reg_delivered = sum(1 for cn in rsp["result"]["columns"] if truth[cn] in c.SENSITIVE and
                            c.intended_action("support", truth[cn])[0] == "deny")
        series.append((now, outage_on, l, ncols, reg_delivered))
        k += 1
    pdp.post("/fault", {"on": False})
    during = [s for s in series if s[1]]
    before = [s for s in series if s[0] < 3.0]
    fail[mode] = {
        "requests_before": len(before), "requests_during": len(during),
        "mean_cols_before": statistics.mean(s[3] for s in before),
        "mean_cols_during": statistics.mean(s[3] for s in during) if during else None,
        "frac_requests_with_any_data_during": (sum(1 for s in during if s[3] > 0) / len(during)) if during else None,
        "median_latency_ms_during": statistics.median(s[2] for s in during) * 1e3 if during else None,
        "median_latency_ms_before": statistics.median(s[2] for s in before) * 1e3,
        "mean_denied_attrs_per_request_before": statistics.mean(s[4] for s in before),
        "mean_denied_attrs_per_request_during": statistics.mean(s[4] for s in during) if during else None,
    }
    print("fail", mode, fail[mode], flush=True)
RES["pdp_failure"] = fail

# ---------------------------------------------------------------- E6: ledger
time.sleep(1.0)
lp = os.path.join(OUT, "ledger.jsonl")
n_events = sum(1 for _ in open(lp))
ok = c.verify_chain(lp)
lines = open(lp).read().splitlines()
tam = json.loads(lines[100])
tam["event"]["n_kept"] = tam["event"].get("n_kept", 0) + 1
lines2 = lines[:100] + [json.dumps(tam)] + lines[101:]
tp = os.path.join(OUT, "ledger_tampered.jsonl")
open(tp, "w").write("\n".join(lines2) + "\n")
det = c.verify_chain(tp)
lines3 = lines[:100] + lines[101:]
dp = os.path.join(OUT, "ledger_deleted.jsonl")
open(dp, "w").write("\n".join(lines3) + "\n")
RES["ledger"] = {"events": n_events, "intact_chain_result": ok, "tamper_detected_at_index": det,
                 "deletion_detected_at_index": c.verify_chain(dp)}
os.remove(tp); os.remove(dp)

json.dump(RES, open(os.path.join(OUT, "results.json"), "w"), indent=1)
for p in procs:
    p.terminate()
print("ALL DONE")
