# Load this before working on the project:  source env.sh
export PROJECT_DIR="$HOME/Documents/financial-batch-recovery"
export PATH="$HOME/miniforge3/envs/finproj/bin:$PATH"
export PGDATA="$HOME/finproj-pgdata"
export PGUSER=postgres
export AIRFLOW_HOME="$PROJECT_DIR/airflow_home"
export AIRFLOW__CORE__DAGS_FOLDER="$PROJECT_DIR/dags"
export AIRFLOW__CORE__LOAD_EXAMPLES=False
export AIRFLOW__CORE__EXECUTOR=LocalExecutor
export AIRFLOW__DATABASE__SQL_ALCHEMY_CONN="postgresql+psycopg2://postgres@localhost:5432/airflow_meta"
export AIRFLOW_CONN_FINANCE_DB="postgresql://postgres@localhost:5432/finance"
# macOS safety settings for Airflow's worker processes
export OBJC_DISABLE_INITIALIZE_FORK_SAFETY=YES
export NO_PROXY='*'
