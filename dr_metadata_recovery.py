import json
import requests
from datetime import datetime, timedelta
from airflow import DAG
from airflow.decorators import task
from airflow.providers.mysql.hooks.mysql import MySqlHook
from airflow.models import Variable
from airflow.exceptions import AirflowException

# ==========================================
# 1. 환경 설정 및 상수 정의
# ==========================================
ARGO_SERVER_URL = Variable.get("ARGO_SERVER_URL", default_var="https://argo.internal:2746")
ARGO_TOKEN = Variable.get("ARGO_AUTH_TOKEN", default_var="your-service-account-token")
ARGO_NAMESPACE = "argo-events"
RECOVERY_TEMPLATE_NAME = "dr-service-recovery-template"

default_args = {
    'owner': 'dr_ops_team',
    'depends_on_past': False,
    'start_date': datetime(2025, 1, 1),
    'retries': 1,
    'retry_delay': timedelta(minutes=1),
}

# ==========================================
# 2. Task 로직 정의 (DAG 외부)
# ==========================================

@task(task_id='verify_and_fetch_metadata')
def fetch_valid_config(**context):
    """
    [Logic] n8n 파라미터 수신 -> MySQL 최신 유효 설정 조회 -> 검증된 설정 반환
    """
    # 1. n8n 전달 파라미터 수신
    dag_run = context['dag_run']
    if not dag_run or not dag_run.conf:
        # 테스트를 위해 conf가 없으면 기본값 사용 등의 로직 추가 가능
        print("Warning: No conf received, using default for testing")
        target_service = "default-service"
    else:
        target_service = dag_run.conf.get('service_name')

    print(f"[*] Starting metadata verification for: {target_service}")

    # 2. MySQL 훅을 통한 조회 (Connection ID는 Airflow Admin에서 설정)
    mysql_hook = MySqlHook(mysql_conn_id='dr_metadata_db')
    
    sql = """
        SELECT image_tag, config_path, resource_cpu, resource_mem
        FROM service_deployment_history
        WHERE service_name = %s
          AND deployment_status = 'COMPLETED'
        ORDER BY deployed_at DESC
        LIMIT 1
    """
    
    row = mysql_hook.get_first(sql, parameters=(target_service,))

    if row:
        valid_config = {
            "service_name": target_service,
            "image_tag": row[0],
            "config_path": row[1],
            "resources": {"cpu": row[2], "mem": row[3]},
            "strategy": "rolling_update"
        }
        print(f"✅ Verified Config Found: {valid_config}")
        return valid_config
    else:
        raise AirflowException(f"⛔ No valid configuration found for {target_service}")


@task(task_id='trigger_argo_recovery')
def trigger_argo_via_api(recovery_config: dict):
    """
    [Logic] 검증된 설정을 받아 Argo REST API 호출
    """
    print(f"[*] Triggering Argo Workflow with config: {recovery_config}")

    url = f"{ARGO_SERVER_URL}/api/v1/workflows/{ARGO_NAMESPACE}"
    headers = {
        "Authorization": f"Bearer {ARGO_TOKEN}",
        "Content-Type": "application/json"
    }

    # Argo Payload 구성
    payload = {
        "workflow": {
            "metadata": {
                "generateName": f"dr-recovery-{recovery_config['service_name']}-",
                "labels": {"triggered-by": "airflow-dr-system"}
            },
            "spec": {
                "workflowTemplateRef": {"name": RECOVERY_TEMPLATE_NAME},
                "arguments": {
                    "parameters": [
                        {
                            "name": "recovery_meta", 
                            "value": json.dumps(recovery_config)
                        }
                    ]
                }
            }
        }
    }

    try:
        response = requests.post(url, json=payload, headers=headers, verify=False)
        if response.status_code == 200:
            wf_name = response.json()['metadata']['name']
            print(f"🚀 Argo Workflow Started: {wf_name}")
            return wf_name
        else:
            raise AirflowException(f"❌ Argo API Error: {response.text}")
    except Exception as e:
        raise AirflowException(f"❌ Connection Error: {str(e)}")


# ==========================================
# 3. DAG 파이프라인 구성 (Flow Definition)
# ==========================================

with DAG(
    dag_id='metadata_driven_recovery_pipeline',
    default_args=default_args,
    description='n8n Trigger -> MySQL Verify -> Argo API Call',
    schedule_interval=None,
    catchup=False,
    tags=['DR', 'Failover']
) as dag:

    # 함수 호출 방식으로 Task 의존성 정의 (TaskFlow API)
    # 1. 메타데이터 조회 Task 실행
    config_data = fetch_valid_config()

    # 2. 조회 결과(config_data)를 다음 Task의 인자로 전달
    # Airflow가 자동으로 XCom을 통해 데이터를 넘겨줍니다.
    trigger_argo_via_api(config_data)