<div align="center">

# Iberian Cloud Logistics

![Apache Spark](https://img.shields.io/badge/Apache%20Spark-3.5-E25A1C?logo=apachespark&logoColor=white)
![PySpark](https://img.shields.io/badge/PySpark-Bronze%20%C2%B7%20Gold-E25A1C?logo=apachespark&logoColor=white)
![Scala](https://img.shields.io/badge/Scala-Silver-DC322F?logo=scala&logoColor=white)
![Delta Lake](https://img.shields.io/badge/Delta%20Lake-Medallion-00ADD4)
![Streaming](https://img.shields.io/badge/Structured%20Streaming-foreachBatch-0B5FFF)
![Docker](https://img.shields.io/badge/Docker-cl%C3%BAster%20Spark-2496ED?logo=docker&logoColor=white)
![Microsoft Fabric](https://img.shields.io/badge/Microsoft%20Fabric-Trial-117865?logo=microsoft&logoColor=white)
![Power BI](https://img.shields.io/badge/Power%20BI-web-F2C811?logo=powerbi&logoColor=black)
![Fabric Apps](https://img.shields.io/badge/Fabric%20Apps-Rayfin%20SDK-117865?logo=microsoft&logoColor=white)
![TypeScript](https://img.shields.io/badge/TypeScript-app%20web-3178C6?logo=typescript&logoColor=white)
![SQL analytics endpoint](https://img.shields.io/badge/SQL%20analytics%20endpoint-Lakehouse-0078D4)

Pipeline de **Big Data** con arquitectura **Medallion** (Bronze → Silver → Gold) sobre datos de e-commerce y logística muy sucios, con **ingesta en tiempo real**, tres **data marts** y un **dashboard en Power BI web**. Se desarrolla y prueba en un clúster Spark en **Docker** y se lleva a **Microsoft Fabric**.

<p align="center">
  <img src="images/Iberian_ComercialDashboard.png" alt="Captura principal del proyecto: el dashboard de Power BI, página Comercial" width="400" />
  <img src="images/Iberian_AppSales.png" alt="Página de Ventas de la Fabric App: tarjetas de facturación y pedidos, y gráficos por ciudad y mes" width="400" />
</p>

</div>

>La guía completa, con el código explicado paso a paso, está en [`IberianCloudLogistics.pdf`](IberianCloudLogistics.pdf).

## Qué hace

| Capa | Qué guarda | Tecnología |
|---|---|---|
| **Bronze** | Los datos tal cual llegan, todo como texto, con columnas de auditoría | PySpark |
| **Silver** | Datos limpios, sin duplicados y validados | **Scala** |
| **Gold** | Tres data marts listos para BI | PySpark |

- **Datos realistas y sucios:** un generador crea fechas en 6 formatos, importes como `1.234,56 €`, ciudades con erratas, duplicados, versiones antiguas que llegan tarde, JSON roto y cambios de esquema.
- **Streaming:** Structured Streaming con `foreachBatch` lee ficheros nuevos y los añade a Bronze; Silver los incorpora en cada ejecución.
- **Data marts:** ventas, logística (SLA por transportista) y cliente 360 con segmentación RFM.
- **Dashboard:** informe de tres páginas en Power BI web, sin Power BI Desktop.

## Tecnologías

Apache Spark 3.5 (PySpark y Scala) · Delta Lake · Docker Compose · Microsoft Fabric · Power BI

## Estructura

```
├── Dockerfile · docker-compose.yml
├── jobs/
│   ├── config.py               rutas y formato de tabla (lo único que cambia entre local y Fabric)
│   ├── cleaning.py             esquemas de Bronze y utilidades
│   ├── datagen.py              generador de datos sucios (batch y streaming)
│   ├── 00_generate_data.py     01_bronze.py     02_quality_audit.py
│   ├── 04_gold.py
│   ├── 07_streaming.py
│   └── run_silver.sh · run_all.sh
├── scala/Silver.scala          capa Silver: toda la limpieza
├── fabric/                     notebook para Microsoft Fabric
├── Iberian_App/                Fabric App
└── data/                       datos y lakehouse generados
```

## Inicio rápido

Requisitos: **Docker Desktop** (≈6 GB de RAM libres). Los comandos están pensados para PowerShell.

```powershell
# 1. Levantar el clúster (1 master + 2 workers + cliente)
docker compose up -d --build

# 2. Ejecutar el pipeline completo (genera datos, Bronze, auditoría, Silver, Gold...)
docker compose exec -e TODAY=2026-11-24 client bash /app/jobs/run_all.sh
```

La interfaz del master está en <http://localhost:8080>: tienen que aparecer los dos workers como `ALIVE`.

![(Interfaz web del master Spark con los 2 workers en estado ALIVE)](images/Iberian_Spark.png)

Al terminar, los tres CSV para Power BI quedan en `data/export_bi/`.

### Streaming (dos terminales)

```powershell
# Terminal A: consumidor
docker compose exec client spark-submit --master spark://spark-master:7077 /app/jobs/07_streaming.py

# Terminal B: generador de eventos
docker compose exec client python3 /app/jobs/datagen.py stream --mode generate --interval 3
```

Después, para llevar lo nuevo a los data marts:

```powershell
docker compose exec client bash /app/jobs/run_silver.sh
docker compose exec client spark-submit --master spark://spark-master:7077 /app/jobs/04_gold.py
```

![(Terminal con el consumidor mostrando varios micro-batches [batch N] recibidos=...)](images/Iberian_BatchRecibidos.png)

## Resultados de referencia

Con la semilla 42 y `TODAY=2026-11-24` (2.000 clientes, 30.000 pedidos):

| | Bronze | Silver |
|---|---|---|
| Clientes | 2.249 | 1.987 |
| Pedidos | 32.775 | 26.794 |

El 18,25 % de las filas de pedidos no llega a Silver (duplicados e inválidos). Gold genera 2.455, 191 y 1.977 filas en sus tres data marts.

![(Salida de la auditoría de calidad o de run_silver.sh con los conteos de Bronze y Silver)](images/Iberian_AuditoriaCalidad.png)

## Data marts

| Data mart | Responde a |
|---|---|
| `dm_sales_performance` | ¿Dónde, cuándo y qué vendemos? |
| `dm_logistics_sla` | ¿Qué transportista falla más y dónde? |
| `dm_customer_360_rfm` | ¿Quiénes son los mejores clientes y a quién estamos perdiendo? |

## Dashboard

Informe de tres páginas en Power BI web, construido sobre las tablas Gold (desde Fabric) o sobre los CSV exportados.

### Comercial
![(Página Comercial del dashboard: facturación, pedidos, ticket medio por ciudad y evolución mensual)](images/Iberian_ComercialDashboard.png)

### Operaciones y SLA
![(Página de Operaciones y SLA: entregas a tiempo y retraso medio por transportista, mapa de calor por ciudad)](images/Iberian_SLADashboard.png)

### Clientes y RFM
![(Página de Clientes y RFM: reparto por segmento, dispersión frecuencia/gasto y tabla de clientes en riesgo)](images/Iberian_ClientesDashboard.png)

## Microsoft Fabric

El mismo código se ejecuta en Fabric: `fabric/Iberian_Fabric.ipynb` se genera a partir de `jobs/` y de `scala/Silver.scala` (la celda de Silver usa `%%spark`). Las tablas Gold se registran en un Lakehouse y, desde su SQL analytics endpoint, se crea un modelo semántico (Direct Lake) para el informe.

```powershell
python fabric/build_fabric_notebook.py
```

![(Lakehouse de Fabric con las tablas bronze_*, silver_* y gold_dm_* en la sección Tables)](images/Iberian_Fabric.png)

> **Cuenta:** Fabric y Power BI web piden una cuenta de trabajo o de centro educativo; un correo personal no vale directamente. La prueba gratuita dura 60 días. Los CSV de `data/export_bi/` permiten rehacer el dashboard aunque caduque la prueba.

## Fabric App

Además del dashboard, los tres data marts Gold se consumen desde una **Fabric App** (SDK Rayfin, TypeScript) desplegada en el mismo workspace de Microsoft Fabric. La app lee las tablas `gold_dm_*` del Lakehouse a través de su **SQL analytics endpoint** con el conector `fabric-sqlanalytics` (solo lectura) y las muestra en tres páginas, igual que el informe de Power BI.

| Página | Tabla Gold | Qué muestra |
|---|---|---|
| Ventas | `gold_dm_sales_performance` | Facturación, pedidos y ticket medio por ciudad y mes |
| Logística | `gold_dm_logistics_sla` | Rendimiento y retrasos por transportista |
| Clientes | `gold_dm_customer_360_rfm` | Segmentos RFM y clientes en riesgo |

### Ventas
![(Página de Ventas de la Fabric App: tarjetas de facturación y pedidos, y gráficos por ciudad y mes)](images/Iberian_AppSales.png)

### Logística
![(Página de Logística de la Fabric App: SLA y retraso medio por transportista)](images/Iberian_AppLogistics.png)

### Clientes
![(Página de Clientes de la Fabric App: reparto por segmento RFM y clientes en riesgo)](images/Iberian_AppCustomer.png)

## Plan de producción

1. **Desarrollo y pruebas** en Docker, con el generador de datos.
2. **Despliegue** en Fabric: código en Git y ejecución del notebook.
3. **Orquestación** con un *Data Pipeline* programado (batch diario; Silver y Gold frecuentes si hay streaming).
4. **Consumo** en Power BI con un modelo semántico sobre Gold.
5. **Operación:** Monitor hub, `OPTIMIZE` periódico y alerta si sube el porcentaje de filas descartadas.

`datagen.py` no se despliega: solo simula la fuente. En producción, la lectura del streaming se sustituye por Kafka, Event Hubs o un Eventstream sin tocar el resto.

## Limitaciones

- Silver no guarda los registros descartados: para analizarlos hay que volver a Bronze.
- Los días de entrega que faltan se imputan con los prometidos (se marcan con `actual_days_imputed`), lo que mejora un poco el SLA.
- Silver y Gold se recalculan enteros en cada ejecución.
