# bank-fraud-azure
# Real-Time Card Authorizations & Fraud (Azure PoC)

PoC end-to-end en Azure con arquitectura **Medallion**:  
Event Hubs (Kafka endpoint) → Databricks (PySpark/Structured Streaming) → Delta Lake en ADLS Gen2 → Power BI / Synapse.  
Ingiere autorizaciones de tarjeta en tiempo (casi) real, limpia/enriquece, genera features de riesgo y publica un modelo estrella (Gold) con KPIs.

---
<p align="center">
  <img src="Workflow.jpg" width="700" alt="Architecture Diagram">
</p>

## 🧭 Objetivos

- Ingesta streaming de autorizaciones (JSON) con escritura **exactly-once** a Bronze.  
- Capa Silver: parseo, calidad de datos, joins con catálogos y generación de features.  
- Capa Gold: DimMerchant (snapshot), DimCustomer (SCD2 opcional), Fact_Authorizations y Alertas.  
- Dashboard de tasa de rechazo, latencia, volumen por canal/MCC/merchant.

---

## 📦 Estructura del repositorio


---

## 🧱 Arquitectura (Medallion)

```text
[Simulator JSON] -> Event Hubs (Kafka)
        |                     |
        v                     v
 Databricks 01 (stream)  ->  Delta Bronze (raw_json + checkpoints)
                                 |
                                 v
                       Databricks 02 (stream)
                      parseo + DQ + features + joins
                                 |
                                 v
                         Delta Silver ----------------\
                                                       \
                                         Databricks 03 (batch)
                               Dims (snapshot/SCD2) + Fact + Alertas
                                                       |
                                                       v
                                 Delta Gold -> Power BI / Synapse
NS = <<namespace>>.servicebus.windows.net
HUB = auth-events
EH_CONNECTION_STRING = <<EventHubsConnectionString>>
STORAGE = <<storage_account>>
CONTAINER = <<container>>
