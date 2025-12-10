# DRWorkflowEngine

Cloud-Native based DR workflow engine using Airflow, Argo

본 저장소는 클라우드 인프라 장애 발생 시, **메타데이터(Metadata)**를 기반으로 검증된 최신 설정(Last Known Good Configuration)을 동적으로 추출하고 복구하는 **지능형 DR 자동화 시스템**의 소스 코드 및 컴포넌트 명세서를 포함합니다.

## 📖 Project Overview

기존의 정적인 스크립트 기반 복구 방식의 한계를 극복하기 위해, 전체 복구 프로세스를 **감지(Sensor)**, **판단(Controller)**, **실행(Actuator)**의 유닛 단위 컴포넌트로 모듈화하였습니다.

- **Objective:** 데이터 정합성이 보장된 동적 복구(Dynamic Recovery) 구현
- **Core Tech:** Apache Airflow (Control Plane) + Argo Workflows (Execution Plane)
- **Interface:** n8n & MCP (Model Context Protocol) 기반의 AI Agent 연동

## 🏗 System Architecture

시스템은 **n8n(감지/트리거) → Airflow(검증/제어) → Argo(실행)**의 3단계 파이프라인으로 구성됩니다.

```mermaid
graph LR
    subgraph "Interface Layer"
        User[Ops / AI Agent] -- Webhook/MCP --> n8n[n8n Gateway]
    end

    subgraph "Control Plane (Airflow)"
        n8n -- Trigger DAG --> AF[Airflow DAG]
        AF -- 1. Fetch Metadata --> DB[(MySQL Metadata DB)]
        AF -- 2. Inject Config --> ArgoAPI[Argo Trigger Operator]
    end

    subgraph "Execution Plane (Argo)"
        ArgoAPI -- REST API --> ArgoServer[Argo Workflow Server]
        ArgoServer -- 3. Deploy Pods --> K8s[Kubernetes Cluster]
    end
```
