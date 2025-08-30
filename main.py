# main.py
import os, io
from typing import Optional
from fastapi import FastAPI, UploadFile, File, Query
from fastapi.responses import HTMLResponse, JSONResponse
from fastapi.middleware.cors import CORSMiddleware
import pandas as pd
from sqlalchemy import create_engine, text
from sqlalchemy.engine import Engine

# ===== Configura tu MySQL =====
DB_HOST = os.getenv("DB_HOST", "127.0.0.1")
DB_USER = os.getenv("DB_USER", "root")
DB_PASS = os.getenv("DB_PASS", "1613")   # <--- CAMBIA ESTO
DB_NAME = os.getenv("DB_NAME", "tienda_alpaca_dw")
DATABASE_URL = f"mysql+pymysql://{DB_USER}:{DB_PASS}@{DB_HOST}/{DB_NAME}?charset=utf8mb4"

engine: Engine = create_engine(DATABASE_URL, pool_pre_ping=True, pool_recycle=3600)

app = FastAPI(title="DW Alpaca - Ingesta & KPIs", version="1.0.0")
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"], allow_credentials=True,
    allow_methods=["*"], allow_headers=["*"],
)

FORM_HTML = """
<!doctype html><html><head><meta charset="utf-8"><title>Ingesta Batch</title></head>
<body>
  <h2>Ingesta Batch (CSV/XLSX)</h2>

  <h3>Clientes</h3>
  <form action="/ingesta/clientes" method="post" enctype="multipart/form-data">
    <input type="file" name="file" accept=".csv,.xlsx" required>
    <button type="submit">Subir clientes</button>
  </form>

  <h3>Productos</h3>
  <form action="/ingesta/productos" method="post" enctype="multipart/form-data">
    <input type="file" name="file" accept=".csv,.xlsx" required>
    <button type="submit">Subir productos</button>
  </form>

  <h3>Ventas</h3>
  <form action="/ingesta/ventas" method="post" enctype="multipart/form-data">
    <input type="file" name="file" accept=".csv,.xlsx" required>
    <button type="submit">Subir ventas</button>
  </form>

  <p>Probar KPIs: <code>/api/kpi?anio=2024&categoria=Sacos&limit=20</code></p>
  <p>Docs: <a href="/docs">/docs</a></p>
</body></html>
"""

@app.get("/", response_class=HTMLResponse)
def home():
    return FORM_HTML

# ---------- Helpers ----------
def read_table(file: UploadFile) -> pd.DataFrame:
    content = file.file.read()
    file.file.seek(0)
    if file.filename.lower().endswith(".csv"):
        return pd.read_csv(io.BytesIO(content))
    elif file.filename.lower().endswith(".xlsx"):
        return pd.read_excel(io.BytesIO(content))
    else:
        raise ValueError("Solo CSV/XLSX permitidos.")

def chunk_iter(df: pd.DataFrame, size: int = 5000):
    for i in range(0, len(df), size):
        yield df.iloc[i:i+size].copy()

# ---------- Ingesta: Clientes ----------
@app.post("/ingesta/clientes")
def ingesta_clientes(file: UploadFile = File(...)):
    df = read_table(file)
    esperadas = {"nombre_completo","email","telefono","departamento","provincia","distrito","tipo_cliente","fecha_registro","estado_cliente"}
    df.columns = [c.lower() for c in df.columns]
    faltan = esperadas - set(df.columns)
    if faltan:
        return JSONResponse({"ok": False, "msg": f"Columnas requeridas: {sorted(list(esperadas))}"}, status_code=400)

    sql = text("""
      INSERT INTO dim_clientes (nombre_completo,email,telefono,departamento,provincia,distrito,tipo_cliente,fecha_registro,estado_cliente)
      VALUES (:nombre_completo,:email,:telefono,:departamento,:provincia,:distrito,:tipo_cliente,:fecha_registro,:estado_cliente)
      ON DUPLICATE KEY UPDATE
        nombre_completo=VALUES(nombre_completo),
        telefono=VALUES(telefono),
        departamento=VALUES(departamento),
        provincia=VALUES(provincia),
        distrito=VALUES(distrito),
        tipo_cliente=VALUES(tipo_cliente),
        fecha_registro=VALUES(fecha_registro),
        estado_cliente=VALUES(estado_cliente)
    """)
    total = 0
    with engine.begin() as conn:
        for chunk in chunk_iter(df, 5000):
            conn.execute(sql, chunk.to_dict(orient="records"))
            total += len(chunk)
    return {"ok": True, "insertados_o_actualizados": total}

# ---------- Ingesta: Productos ----------
@app.post("/ingesta/productos")
def ingesta_productos(file: UploadFile = File(...)):
    df = read_table(file)
    esperadas = {"nombre_producto","categoria","tipo_alpaca","color","talla","precio_unitario","costo_produccion","proveedor","fecha_creacion","estado_producto"}
    df.columns = [c.lower() for c in df.columns]
    faltan = esperadas - set(df.columns)
    if faltan:
        return JSONResponse({"ok": False, "msg": f"Columnas requeridas: {sorted(list(esperadas))}"}, status_code=400)

    sql = text("""
      INSERT INTO dim_productos (nombre_producto,categoria,tipo_alpaca,color,talla,precio_unitario,costo_produccion,proveedor,fecha_creacion,estado_producto)
      VALUES (:nombre_producto,:categoria,:tipo_alpaca,:color,:talla,:precio_unitario,:costo_produccion,:proveedor,:fecha_creacion,:estado_producto)
      ON DUPLICATE KEY UPDATE
        categoria=VALUES(categoria),
        tipo_alpaca=VALUES(tipo_alpaca),
        color=VALUES(color),
        talla=VALUES(talla),
        precio_unitario=VALUES(precio_unitario),
        costo_produccion=VALUES(costo_produccion),
        proveedor=VALUES(proveedor),
        fecha_creacion=VALUES(fecha_creacion),
        estado_producto=VALUES(estado_producto)
    """)
    total = 0
    with engine.begin() as conn:
        for chunk in chunk_iter(df, 5000):
            conn.execute(sql, chunk.to_dict(orient="records"))
            total += len(chunk)
    return {"ok": True, "insertados_o_actualizados": total}

# ---------- Ingesta: Ventas (usa tu SP y Trigger) ----------
@app.post("/ingesta/ventas")
def ingesta_ventas(file: UploadFile = File(...)):
    df = read_table(file)
    esperadas = {"email_cliente","nombre_producto","fecha","nombre_empleado","numero_factura","cantidad_vendida",
                 "precio_venta_unitario","descuento_aplicado","metodo_pago","canal_venta"}
    df.columns = [c.lower() for c in df.columns]
    faltan = esperadas - set(df.columns)
    if faltan:
        return JSONResponse({"ok": False, "msg": f"Columnas requeridas: {sorted(list(esperadas))}"}, status_code=400)

    call = text("""
      CALL sp_insert_venta_por_naturales(
        :email_cliente,:nombre_producto,:fecha,:nombre_empleado,:numero_factura,
        :cantidad_vendida,:precio_venta_unitario,:descuento_aplicado,:metodo_pago,:canal_venta
      )
    """)
    total = 0
    with engine.begin() as conn:
        for chunk in chunk_iter(df, 2000):
            for row in chunk.to_dict(orient="records"):
                conn.execute(call, row)
            total += len(chunk)
    return {"ok": True, "ventas_procesadas": total}

# ---------- GET KPIs desde la VIEW ----------
@app.get("/api/kpi")
def api_kpi(anio: Optional[int] = Query(None, alias="anio"),
            categoria: Optional[str] = None,
            canal: Optional[str] = None,
            limit: int = 100):
    q = """
      SELECT año, mes, nombre_mes, categoria, canal_venta,
             unidades, ventas_brutas, utilidad_bruta, precio_promedio, clientes_unicos
      FROM vw_kpi_mensual
      WHERE 1=1
    """
    params = {}
    if anio is not None:
        q += " AND año = :anio"; params["anio"] = anio
    if categoria:
        q += " AND categoria = :categoria"; params["categoria"] = categoria
    if canal:
        q += " AND canal_venta = :canal"; params["canal"] = canal
    q += " ORDER BY año DESC, mes DESC LIMIT :lim"; params["lim"] = limit

    with engine.begin() as conn:
        rows = conn.execute(text(q), params).mappings().all()
        return {"ok": True, "rows": rows}
