# TradeOps AI
**From Commodity Data to Intelligent Business Decisions.**

Cloud-native agentic commodity intelligence platform: AWS S3 medallion lakehouse, Airflow, Databricks/PySpark/Delta Lake, PostgreSQL + pgvector, FastAPI, React, LangGraph agents and RAG.

> Independent portfolio project inspired by commodity trading operations. Not affiliated with Trafigura and uses no proprietary Trafigura data. Shipment and supplier data are synthetic.

## Progress
- [x] Stage 1: Repo, Postgres schema, risk scoring
- [ ] Stage 2: AWS S3 + IAM + Budgets
- [ ] Stage 3: Data ingestion
- [ ] Stage 4: Databricks medallion
- [ ] Stage 5: Airflow
- [ ] Stage 6: Postgres sync + FastAPI
- [ ] Stage 7: Machine learning
- [ ] Stage 8: LangGraph agents + RAG
- [ ] Stage 9: React frontend
- [ ] Stage 10: Testing + deployment

## Quick start
```bash
cp .env.example .env      # set a real password
docker compose up -d
pip install -r requirements.txt
pytest -q
```
