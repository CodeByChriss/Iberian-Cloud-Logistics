"""GENERADOR DE DATOS REALISTAS Y MUY SUCIOS (batch + streaming). Una sola fuente de verdad.

  python datagen.py batch  --customers 2000 --orders 30000 --future 1500 --dirt 1.0 --seed 42
  python datagen.py stream --mode generate --interval 3 --batch-size 8 --duration 0
  python datagen.py stream --mode replay   --interval 3 --batch-size 8

--dirt multiplica la suciedad (0 = datos limpios, 1 = normal, 2 = muy sucio).
Todo se genera 'limpio' primero y después se ensucia campo a campo (como pasa en la vida real).
En producción este fichero NO se despliega: los datos reales llegan de las fuentes (Kafka/Event Hubs/ficheros)."""
import argparse, json, math, os, random, time
from datetime import datetime, timedelta
from config import LOCAL_LANDING, LOCAL_STREAM_IN, LOCAL_REPLAY

FIRST = ["Antonio", "María", "José", "Carmen", "Manuel", "Ana", "Francisco", "Laura", "David", "Marta", "Javier",
         "Lucía", "Daniel", "Paula", "Carlos", "Elena", "Miguel", "Sara", "Alejandro", "Cristina", "Pablo", "Raquel",
         "Álvaro", "Beatriz", "Sergio", "Irene", "Adrián", "Nuria", "Iván", "Rocío", "Joaquín", "Inés", "Rubén", "Mónica"]
LAST = ["García", "Rodríguez", "González", "Fernández", "López", "Martínez", "Sánchez", "Pérez", "Gómez", "Martín",
        "Jiménez", "Ruiz", "Hernández", "Díaz", "Moreno", "Muñoz", "Álvarez", "Romero", "Alonso", "Gutiérrez", "Navarro",
        "Torres", "Domínguez", "Vázquez", "Ramos", "Gil", "Ramírez", "Serrano", "Blanco", "Molina", "Castro", "Ortega"]
CITIES = [("Madrid", 30), ("Barcelona", 24), ("Valencia", 12), ("Sevilla", 8), ("Bilbao", 6), ("Zaragoza", 6),
          ("Málaga", 8), ("Palma", 3), ("Valladolid", 3)]
DOMAINS = [("gmail.com", 45), ("hotmail.com", 15), ("outlook.es", 12), ("yahoo.es", 8), ("icloud.com", 5), ("empresa.es", 15)]
CATEGORIES = [("Electrónica", 180, 22), ("Hogar", 45, 20), ("Moda", 35, 28), ("Deportes", 50, 12), ("Alimentación", 12, 18)]
CARRIERS = {"ExpressIberia": (0.08, [1, 2], 35), "TransNorte": (0.22, [2, 3, 5], 25),
            "EcoLogix": (0.18, [3, 5], 15), "RápidoSur": (0.12, [1, 2, 3], 25)}
STATUS_TXT = {"DELIVERED": ["DELIVERED", "delivered", "Delivered ", "Entregado", "ENTREGADO", "delivred"],
              "IN_TRANSIT": ["IN_TRANSIT", "in transit", "En tránsito", "EN TRANSITO", "in_transit "],
              "CANCELLED": ["CANCELLED", "cancelled", "Cancelado", "CANCELED", "cancelled "],
              "RETURNED": ["RETURNED", "returned", "Devuelto", "DEVUELTO"],
              "CREATED": ["CREATED", "created", "Pendiente", "pending", "Nuevo"]}

# ------------------------------------------------------------------ utilidades de suciedad
class Ctx:
    def __init__(self, rng, dirt, n_customers):
        self.rng, self.level, self.n_customers = rng, dirt, n_customers
    def hit(self, p):
        return self.rng.random() < min(1.0, p * self.level)

def drop_accents(s):
    for a, b in zip("áéíóúüñÁÉÍÓÚÑ", "aeiouunAEIOUN"):
        s = s.replace(a, b)
    return s

def typo(rng, s):
    if len(s) < 4:
        return s
    i = rng.randrange(1, len(s) - 1); op = rng.choice(["del", "swap", "rep"])
    if op == "del": return s[:i] + s[i + 1:]
    if op == "swap": return s[:i] + s[i + 1] + s[i] + s[i + 2:]
    return s[:i] + rng.choice("aeiourstnl") + s[i + 1:]

def messy_text(ctx, s):
    """Variante sucia de un texto: mayúsculas, espacios, sin tildes o con errata."""
    r = ctx.rng.random()
    if r < .25: return s.upper()
    if r < .45: return s.lower()
    if r < .65: return " " + s + " "
    if r < .85: return drop_accents(s)
    return typo(ctx.rng, s)

def fmt_date(ctx, d, p=0.3):
    if not ctx.hit(p):
        return d.strftime("%Y-%m-%d")
    return d.strftime(ctx.rng.choice(["%d/%m/%Y", "%d/%m/%Y", "%d-%m-%Y", "%Y/%m/%d", "%d.%m.%Y", "%Y-%m-%dT%H:%M:%S"]))

def fmt_money(ctx, x, p=0.2):
    if not ctx.hit(p):
        return round(x, 2)
    r = ctx.rng.random()
    if r < .35: return f"{x:.2f}"
    if r < .65: return f"{x:.2f}".replace(".", ",")
    if r < .80: return f"{x:,.2f}".replace(",", "X").replace(".", ",").replace("X", ".")
    if r < .92: return f"{x:.2f}".replace(".", ",") + " €"
    return f"{x:.2f} EUR"

def fmt_ts(ctx, dt):
    if ctx.hit(0.01): return None
    return dt.strftime("%Y-%m-%d %H:%M:%S") if ctx.hit(0.1) else dt.strftime("%Y-%m-%dT%H:%M:%S")

def dirty_id(ctx, prefix, n, width, p=0.12):
    if not ctx.hit(p): return f"{prefix}-{n:0{width}d}"
    return ctx.rng.choice([f"{prefix.lower()}-{n:0{width}d}", f"{prefix}{n:0{width}d}", f" {prefix}-{n:0{width}d} ", str(n)])

def corrupt_lines(ctx, lines):
    out = []
    for ln in lines:
        if ctx.hit(0.002): out.append(ln[: ctx.rng.randrange(5, max(6, len(ln) - 1))])      # JSON truncado
        elif ctx.hit(0.001): out.extend([ln, ""])                                             # línea en blanco
        elif ctx.hit(0.0007): out.extend([ln, "<<ERROR upstream timeout>>"])                  # basura del sistema origen
        else: out.append(ln)
    return out

def write_lines(path, lines):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", encoding="utf-8") as f:
        f.write("\n".join(lines))

def wchoice(rng, pairs):
    return rng.choices([p[0] for p in pairs], weights=[p[-1] for p in pairs])[0]

# ------------------------------------------------------------------ CLIENTES
def make_customer(ctx, i, ref):
    rng = ctx.rng
    first, last = rng.choice(FIRST), rng.choice(LAST)
    last2 = rng.choice(LAST) if rng.random() < .6 else ""
    local = drop_accents(f"{first}.{last}".lower()) + (str(rng.randint(1, 99)) if rng.random() < .4 else "")
    signup = ref - timedelta(days=rng.randint(10, 900))
    return {"i": i, "name": f"{first} {last} {last2}".strip(), "email": f"{local}@{wchoice(rng, DOMAINS)}",
            "phone": f"6{rng.randint(10000000, 99999999)}", "city": wchoice(rng, CITIES),
            "segment": rng.choices(["VIP", "ESTANDAR", "BASICO"], weights=[10, 50, 40])[0],
            "age": max(18, min(85, int(rng.gauss(42, 14)))), "signup": signup,
            "updated": signup + timedelta(days=rng.randint(0, 5), hours=rng.randint(0, 23))}

def raw_customer(ctx, c, id_key="customer_id"):
    r = ctx.rng
    name = c["name"]
    if ctx.hit(.12): name = messy_text(ctx, name)
    if ctx.hit(.03): name = name.replace(" ", "  ")
    if ctx.hit(.01): name = None
    email = c["email"]
    if ctx.hit(.05): email = email.upper()
    if ctx.hit(.02): email = " " + email + " "
    if ctx.hit(.03): email = email.replace("gmail.com", r.choice(["gmial.com", "gmail.con", "gmail.co"]))
    if ctx.hit(.02): email = email.replace("@", "")
    if ctx.hit(.005): email = email.replace("@", "@@")
    if ctx.hit(.01): email = email.split(".")[0] + "@" + "gmail"
    if ctx.hit(.03): email = r.choice([None, "N/A", "", "-"])
    ph = c["phone"]
    ph = ph if not ctx.hit(.6) else r.choice([f"{ph[:3]} {ph[3:5]} {ph[5:7]} {ph[7:]}", f"+34 {ph}", f"0034 {ph}",
                                               f"{ph[:3]}-{ph[3:6]}-{ph[6:]}", f"(+34) {ph}"])
    if ctx.hit(.03): ph = ph[:6]
    if ctx.hit(.25): ph = None
    city = c["city"]
    if ctx.hit(.12): city = messy_text(ctx, city)
    if ctx.hit(.02): city = None
    seg = c["segment"]
    if ctx.hit(.15): seg = r.choice(["vip", " VIP ", "Estándar", "estandar", "Basico", "básico", "standard", "BASIC"])
    if ctx.hit(.08): seg = None
    age = c["age"]
    if ctx.hit(.06): age = None
    elif ctx.hit(.01): age = -10
    elif ctx.hit(.005): age = 999
    elif ctx.hit(.005): age = 0
    elif ctx.hit(.005): age = 1985                    # han puesto el año de nacimiento
    elif ctx.hit(.10): age = str(age)
    rec = {id_key: dirty_id(ctx, "CUST", c["i"], 4, .08), "full_name": name, "email": email, "phone": ph,
           "city": city, "segment": seg, "age": age, "signup_date": fmt_date(ctx, c["signup"]),
           "updated_at": fmt_ts(ctx, c["updated"])}
    if ctx.hit(.005): rec[id_key] = None
    return rec

def customer_files(ctx, n, ref):
    """3 extracciones del CRM: la 2ª y la 3ª traen actualizaciones y reenvíos de clientes ya vistos."""
    cs = [make_customer(ctx, i, ref) for i in range(1, n + 1)]
    r = ctx.rng
    files = {1: [], 2: [], 3: []}
    for c in cs:
        files[1 if c["i"] <= n * 0.55 else 2].append(raw_customer(ctx, c))
    for c in r.sample(cs, k=int(n * 0.10)):                       # clientes que cambian de ciudad/email
        c2 = dict(c); c2["updated"] = c["updated"] + timedelta(days=r.randint(30, 300))
        c2["city"] = wchoice(r, CITIES); c2["email"] = c2["email"].replace("@", ".new@")
        files[3].append(raw_customer(ctx, c2))
    for _ in range(max(1, int(n * 0.02))):                         # reenvío exacto
        files[3].append(dict(r.choice(files[1] or files[2])))
    for k in range(max(2, int(n * 0.004))):                        # clientes de prueba
        files[2].append({"customer_id": f"TEST-{k}", "full_name": "TEST USER", "email": "test@test.com", "phone": "600000000",
                         "city": "Madrid", "segment": "VIP", "age": 30, "signup_date": fmt_date(ctx, ref), "updated_at": None})
    return files

# ------------------------------------------------------------------ PEDIDOS
def pick_status(ctx, age_days, promised):
    r = ctx.rng.random()
    if r < 0.06: return "CANCELLED"
    if age_days < 1: return "CREATED" if r < .75 else "IN_TRANSIT"
    if age_days <= promised: return "IN_TRANSIT"
    if age_days <= promised + 3: return "IN_TRANSIT" if r < .5 else "DELIVERED"
    return "RETURNED" if r < .11 else "DELIVERED"

def deliver(ctx, c):
    """Fija entrega real: promised + retraso según el transportista."""
    late_p, _, _ = CARRIERS[c["carrier"]]
    r = ctx.rng
    delta = r.choice([1, 1, 2, 3, 4]) if r.random() < late_p else r.choice([0, 0, 0, 0, -1])
    c["actual"] = max(1, c["promised"] + delta)

def make_order(ctx, order_no, cust_no, order_dt, now):
    r = ctx.rng
    cat, mean, _ = r.choices(CATEGORIES, weights=[x[2] for x in CATEGORIES])[0]
    price = min(3000.0, max(2.0, r.lognormvariate(math.log(mean), 0.6)))
    qty = r.choices([1, 2, 3, 4, 5, 6], weights=[60, 24, 8, 4, 2, 2] if cat != "Alimentación" else [30, 25, 20, 12, 8, 5])[0]
    carrier = r.choices(list(CARRIERS), weights=[v[2] for v in CARRIERS.values()])[0]
    promised = r.choice(CARRIERS[carrier][1])
    gross = qty * price
    ship = 0.0 if gross >= 60 else r.choice([3.99, 4.99, 5.99, 7.49])
    status = pick_status(ctx, (now - order_dt).total_seconds() / 86400, promised)
    c = {"no": order_no, "cust": cust_no, "dt": order_dt, "cat": cat, "qty": qty, "price": round(price, 2),
         "ship": ship, "carrier": carrier, "status": status, "promised": promised, "actual": None}
    if status in ("DELIVERED", "RETURNED"):
        deliver(ctx, c)
        c["updated"] = min(now, order_dt + timedelta(days=c["actual"], hours=r.randint(0, 10)))
    else:
        c["updated"] = min(now, order_dt + timedelta(hours=r.randint(1, 30)))
    return c

def raw_order(ctx, c, extra_cols=False):
    r = ctx.rng
    test = ctx.hit(.003)
    oid = f"TEST-{c['no']:06d}" if test else dirty_id(ctx, "ORD", c["no"], 6, .02)
    if ctx.hit(.003): oid = None
    cust_no = c["cust"]
    if ctx.hit(.015): cust_no = ctx.n_customers + r.randint(1, 200)       # cliente que no existe
    cid = dirty_id(ctx, "CUST", cust_no, 4, .12)
    if ctx.hit(.03): cid = None                                            # compra como invitado
    if test: cid = "TEST-USER"
    if ctx.hit(.005): od = None
    elif ctx.hit(.003): od = r.choice(["0000-00-00", "31/02/2026", "ayer", "N/A"])
    elif ctx.hit(.002): od = fmt_date(ctx, c["dt"] + timedelta(days=r.randint(400, 1000)), 0)
    else: od = fmt_date(ctx, c["dt"])
    cat = None if ctx.hit(.01) else (messy_text(ctx, c["cat"]) if ctx.hit(.08) else c["cat"])
    q = c["qty"]
    if ctx.hit(.01): q = r.choice([None, "N/A"])
    elif ctx.hit(.005): q = 0
    elif ctx.hit(.005): q = -q
    elif ctx.hit(.002): q = 999
    elif ctx.hit(.08): q = str(q)
    elif ctx.hit(.01): q = f"{q} uds"
    p = c["price"]
    if ctx.hit(.01): pr = None
    else:
        if ctx.hit(.005): p = -p
        elif ctx.hit(.003): p = 0
        elif ctx.hit(.004): p = p * 100
        pr = fmt_money(ctx, p, .2)
    s = c["ship"]
    sh = None if ctx.hit(.02) else fmt_money(ctx, -s if ctx.hit(.003) else s, .15)
    car = c["carrier"]
    if ctx.hit(.01): car = None
    elif ctx.hit(.10): car = r.choice([car.upper(), car.lower(), " " + car, drop_accents(car), car.replace("Express", "Express "),
                                       car.lower().replace("iberia", "_iberia"), typo(r, car)])
    st = r.choice(STATUS_TXT[c["status"]]) if ctx.hit(.25) else c["status"]
    if ctx.hit(.02): st = typo(r, st)
    pd_ = c["promised"]
    pd_ = None if ctx.hit(.01) else (r.choice([f"{pd_} días", f"{pd_}d", str(pd_)]) if ctx.hit(.05) else pd_)
    ad = c["actual"]
    if ad is not None:
        if ctx.hit(.04): ad = None
        elif ctx.hit(.005): ad = -1
        elif ctx.hit(.02): ad = "N/A"
        elif ctx.hit(.05): ad = str(ad)
    rec = {"order_id": oid, "customer_id": cid, "order_date": od, "product_category": cat, "quantity": q,
           "unit_price": pr, "shipping_cost": sh, "carrier": car, "delivery_status": st,
           "promised_delivery_days": pd_, "actual_delivery_days": ad, "updated_at": fmt_ts(ctx, c["updated"])}
    if extra_cols:                                                          # columnas nuevas (schema drift)
        rec["channel"] = r.choice(["web", "app", "tienda", "marketplace"])
        if r.random() < .1: rec["coupon_code"] = r.choice(["BF25", "WELCOME10", "VERANO"])
    return rec

def seasonal_weight(d):
    w = 1.0
    if d.month == 11 and d.day >= 24: w += 2.5            # Black Friday
    if d.month == 12 and d.day <= 23: w += 1.5            # Navidad
    if d.month == 1 and d.day >= 7: w += 0.8              # rebajas
    return w * (1.2 if d.weekday() >= 5 else 1.0)

def random_order_dt(ctx, start, end):
    days = (end - start).days
    while True:
        d = start + timedelta(days=ctx.rng.randrange(max(1, days)))
        if ctx.rng.random() < seasonal_weight(d) / 4.5:
            return d + timedelta(seconds=ctx.rng.randrange(86400))

# ------------------------------------------------------------------ BATCH
def generate_batch(customers=2000, orders=30000, future=1500, dirt=1.0, seed=42, today=None,
                   landing=None, replay=None):
    landing, replay = landing or LOCAL_LANDING, replay or LOCAL_REPLAY
    ref = datetime.strptime(today, "%Y-%m-%d") if today else datetime.now().replace(hour=0, minute=0, second=0, microsecond=0)
    ctx = Ctx(random.Random(seed), dirt, customers); r = ctx.rng
    now = ref - timedelta(seconds=1)
    for f in os.listdir(landing) if os.path.isdir(landing) else []:
        if f.startswith("raw_"): os.remove(os.path.join(landing, f))
    # clientes
    for k, rows in customer_files(ctx, customers, ref).items():
        lines = corrupt_lines(ctx, [json.dumps(x, ensure_ascii=False) for x in rows])
        if k == 2 and ctx.hit(1):                                        # un fichero con la clave renombrada (drift)
            lines = [l.replace('"customer_id"', '"customerId"') for l in lines]
        write_lines(f"{landing}/raw_customers_part{k}.json", lines)
    # pedidos (histórico del último año), repartidos por mes como los volcados de un sistema real
    weights = [r.paretovariate(1.3) for _ in range(customers)]
    cust_ids = r.choices(range(1, customers + 1), weights=weights, k=orders)
    start = ref - timedelta(days=365)
    by_month, extra_from = {}, ref - timedelta(days=150)
    for n in range(1, orders + 1):
        dt = random_order_dt(ctx, start, now)
        c = make_order(ctx, n, cust_ids[n - 1], dt, now)
        key = dt.strftime("%Y-%m"); lst = by_month.setdefault(key, [])
        extra = dt >= extra_from
        rec = raw_order(ctx, c, extra)
        lst.append(rec)
        if c["status"] in ("DELIVERED", "RETURNED", "CANCELLED") and r.random() < .06:   # versión antigua que llega tarde
            old = dict(c); old.update(status="IN_TRANSIT", actual=None, updated=dt + timedelta(hours=2))
            lst.append(raw_order(ctx, old, extra))
        if r.random() < .03: lst.append(dict(rec))                                       # reenvío exacto (retry)
    for key, rows in by_month.items():
        r.shuffle(rows)
        lines = corrupt_lines(ctx, [json.dumps(x, ensure_ascii=False) for x in rows])
        if ctx.hit(.15): lines = [l.replace('"customer_id"', '"customerId"') for l in lines]
        write_lines(f"{landing}/raw_orders_{key}.json", lines)
    # pedidos "futuros" apartados para simular streaming con replay
    fut = []
    for n in range(orders + 1, orders + future + 1):
        dt = ref - timedelta(hours=r.randint(0, 40))
        fut.append(json.dumps(raw_order(ctx, make_order(ctx, n, r.randint(1, customers), dt, ref), True), ensure_ascii=False))
    write_lines(f"{replay}/orders_future.jsonl", corrupt_lines(ctx, fut))
    total = sum(len(v) for v in by_month.values())
    print(f"clientes={customers} (3 ficheros) | pedidos={orders} únicos -> {total} registros en {len(by_month)} ficheros"
          f" | replay={future} | dirt={dirt} | ref={ref:%Y-%m-%d}")

# ------------------------------------------------------------------ STREAMING
def drop_file(out, rows, ctx):
    os.makedirs(out, exist_ok=True)
    name = f"orders_{int(time.time() * 1000)}.json"
    tmp = os.path.join(out, "." + name + ".tmp")           # los ficheros que empiezan por '.' los ignora Spark
    with open(tmp, "w", encoding="utf-8") as f:
        f.write("\n".join(corrupt_lines(ctx, rows)))
    os.replace(tmp, os.path.join(out, name))               # renombrado atómico: Spark nunca ve ficheros a medias

def stream_generate(interval=3, batch_size=8, duration=0, dirt=1.0, customers=2000, seed=None, start_id=1_000_000, out=None):
    out = out or LOCAL_STREAM_IN
    ctx = Ctx(random.Random(seed), dirt, customers); r = ctx.rng
    pending, no, t0, tick = [], start_id, time.time(), 0
    while not duration or time.time() - t0 < duration:
        now = datetime.now(); rows = []
        for _ in range(max(1, int(r.gauss(batch_size, batch_size * .3)))):          # pedidos nuevos
            no += 1
            c = make_order(ctx, no, r.randint(1, customers), now, now); c["status"] = "CREATED"; c["actual"] = None
            c["updated"] = now; pending.append(c); rows.append(raw_order(ctx, c, True))
        for c in [p for p in pending if r.random() < .35][:batch_size]:             # cambios de estado de pedidos anteriores
            c["status"] = {"CREATED": "IN_TRANSIT", "IN_TRANSIT": "DELIVERED"}[c["status"]]
            c["updated"] = now
            if c["status"] == "DELIVERED":
                deliver(ctx, c); pending.remove(c)
            rows.append(raw_order(ctx, c, True))
        if rows and r.random() < .1: rows.append(r.choice(rows))                     # reenvío
        drop_file(out, [json.dumps(x, ensure_ascii=False) for x in rows], ctx)
        tick += 1; print(f"[{now:%H:%M:%S}] fichero {tick}: {len(rows)} eventos", flush=True)
        time.sleep(interval)

def stream_replay(file=None, interval=3, batch_size=8, out=None):
    file, out = file or f"{LOCAL_REPLAY}/orders_future.jsonl", out or LOCAL_STREAM_IN
    ctx = Ctx(random.Random(0), 0, 0)
    with open(file, encoding="utf-8") as f:
        lines = f.read().split("\n")
    for i in range(0, len(lines), batch_size):
        os.makedirs(out, exist_ok=True)
        name = f"orders_{int(time.time() * 1000)}.json"
        tmp = os.path.join(out, "." + name + ".tmp")
        with open(tmp, "w", encoding="utf-8") as g: g.write("\n".join(lines[i:i + batch_size]))
        os.replace(tmp, os.path.join(out, name))
        print(f"replay {min(i + batch_size, len(lines))}/{len(lines)}", flush=True); time.sleep(interval)

if __name__ == "__main__":
    ap = argparse.ArgumentParser(); sub = ap.add_subparsers(dest="cmd", required=True)
    b = sub.add_parser("batch")
    b.add_argument("--customers", type=int, default=2000); b.add_argument("--orders", type=int, default=30000)
    b.add_argument("--future", type=int, default=1500); b.add_argument("--dirt", type=float, default=1.0)
    b.add_argument("--seed", type=int, default=42); b.add_argument("--today", default=None)
    s = sub.add_parser("stream")
    s.add_argument("--mode", choices=["generate", "replay"], default="generate")
    s.add_argument("--interval", type=float, default=3); s.add_argument("--batch-size", type=int, default=8)
    s.add_argument("--duration", type=int, default=0); s.add_argument("--dirt", type=float, default=1.0)
    s.add_argument("--customers", type=int, default=2000); s.add_argument("--file", default=None)
    a = ap.parse_args()
    if a.cmd == "batch":
        generate_batch(a.customers, a.orders, a.future, a.dirt, a.seed, a.today)
    elif a.mode == "generate":
        stream_generate(a.interval, a.batch_size, a.duration, a.dirt, a.customers)
    else:
        stream_replay(a.file, a.interval, a.batch_size)
