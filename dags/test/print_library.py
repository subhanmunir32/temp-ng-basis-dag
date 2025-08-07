from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from importlib.metadata import distributions


from datetime import datetime
import sys
import site
import subprocess



# for modules 

# def list_imported_modules():
#     imported_modules = sorted(sys.modules.keys())
#     for module in imported_modules:
#         print(module)


# for libraries and versions

def list_libraries():
    packages_list = sorted(["%s==%s" % (dist.metadata['Name'], dist.version) for dist in distributions()])

    for package in packages_list:
        print(package)

    # print(site.USER_BASE)
    # print(site.USER_SITE)

    # /root/.local
    # /root/.local/lib/python3.12/site-packages


with DAG(dag_id='test_print_library_v1', 
         start_date=datetime(2023, 1, 1), 
         schedule_interval="@once") as dag:
    
    check_packages = PythonOperator(
        task_id="list_packages",
        python_callable=list_libraries
    )

