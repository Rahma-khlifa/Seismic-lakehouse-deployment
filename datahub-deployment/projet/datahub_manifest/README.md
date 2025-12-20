DataHub deployment (Kubernetes manifests)
======================================

This folder contains example Kubernetes manifests and an Ansible deploy playbook to run a minimal DataHub deployment without Helm.

Important notes
- These manifests are a minimal quickstart and are NOT production-ready.
- DataHub requires several dependencies for full functionality: a metadata DB (MySQL/Postgres), Kafka, and Elasticsearch. You must deploy these services and configure the `datahub-config` Kubernetes Secret accordingly before DataHub will operate correctly.
- The playbook will create/update a secret named `datahub-config` in the `datahub` namespace using variables in the playbook (`datahub_db_url`, `datahub_search_url`, `datahub_kafka_bootstrap`).

Quick usage (Ansible control host)
1. Review and, if needed, update `deploy/playbook_deploy_datahub.yml` variables at the top.
2. Run the playbook on the controlplane host (example):

   ansible-playbook -i inventory/hosts.ini deploy/playbook_deploy_datahub.yml

What to deploy for dependencies (examples)
- MySQL for DataHub DB (single-instance) — ensure `datahub_db_url` points to the service
- Elasticsearch 7.x — DataHub expects ES for search/indexing (or use an alternative search backend)
- Kafka + Zookeeper — DataHub ingests events via Kafka

See the repository README for more details and consider using the DataHub official Helm chart or docker-compose for evaluation in local environments.
