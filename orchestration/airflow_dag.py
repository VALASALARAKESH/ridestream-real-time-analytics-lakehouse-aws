"""Optional manual alternative to Step Functions; configure Airflow Variables first."""
from datetime import datetime, timezone
from airflow import DAG
from airflow.models import Variable
from airflow.providers.amazon.aws.operators.emr import EmrServerlessStartJobOperator
with DAG('ridestream_business_snapshot', start_date=datetime(2025,1,1,tzinfo=timezone.utc), schedule=None, catchup=False, max_active_runs=1) as dag:
    run=EmrServerlessStartJobOperator(task_id='spark_job',application_id="{{ var.value.ridestream_emr_app_id }}",execution_role_arn="{{ var.value.ridestream_emr_role_arn }}",job_driver={'sparkSubmit':{'entryPoint':"{{ var.value.ridestream_script_uri }}",'entryPointArguments':['--input_path',"{{ dag_run.conf['input_path'] }}",'--output_path',"{{ dag_run.conf['output_path'] }}"]}})
