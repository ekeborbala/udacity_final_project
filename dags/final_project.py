from datetime import datetime, timedelta
import pendulum
import os
from airflow.decorators import dag
from airflow.operators.dummy_operator import DummyOperator
from final_project_operators.stage_redshift import StageToRedshiftOperator
from final_project_operators.load_fact import LoadFactOperator
from final_project_operators.load_dimension import LoadDimensionOperator
from final_project_operators.data_quality import DataQualityOperator
from udacity.common import final_project_sql_statements
from airflow.operators.postgres_operator import PostgresOperator
from airflow.operators.python_operator import PythonOperator




default_args = {
    'owner': 'udacity',
    'start_date': pendulum.now(),
    'depends_on_past': False,
    'retries': 3,
    'retry_delay': timedelta(minutes=5),
    'email_on_retry': False,
}

@dag(
    default_args=default_args,
    description='Load and transform data in Redshift with Airflow',
    schedule_interval='@hourly',
    catchup=False,
)
def final_project():

    start_operator = DummyOperator(task_id='Begin_execution')

    drop_songplays_table = PostgresOperator(
        task_id="drop_songplays_table",
        postgres_conn_id="redshift",
        sql=final_project_sql_statements.SqlQueries.songplays_table_delete
    )

    drop_songs_table = PostgresOperator(
        task_id="drop_songs_table",
        postgres_conn_id="redshift",
        sql=final_project_sql_statements.SqlQueries.songs_table_delete
    )

    drop_staging_events_table = PostgresOperator(
        task_id="drop_staging_events_table",
        postgres_conn_id="redshift",
        sql=final_project_sql_statements.SqlQueries.staging_events_table_delete
    )

    drop_staging_songs_table = PostgresOperator(
        task_id="drop_staging_songs_table",
        postgres_conn_id="redshift",
        sql=final_project_sql_statements.SqlQueries.staging_songs_table_delete
    )

    drop_time_table = PostgresOperator(
        task_id="drop_time_table",
        postgres_conn_id="redshift",
        sql=final_project_sql_statements.SqlQueries.time_table_delete
    )

    drop_users_table = PostgresOperator(
        task_id="drop_users_table",
        postgres_conn_id="redshift",
        sql=final_project_sql_statements.SqlQueries.users_table_delete
    )

    drop_artists_table = PostgresOperator(
        task_id="drop_artists_table",
        postgres_conn_id="redshift",
        sql=final_project_sql_statements.SqlQueries.artists_table_delete
    )
    
    create_artists_table = PostgresOperator(
        task_id="create_artists_table",
        postgres_conn_id="redshift",
        sql=final_project_sql_statements.SqlQueries.artists_table_create
    )

    create_songplays_table = PostgresOperator(
    task_id="create_songplays_table",
    postgres_conn_id="redshift",
    sql=final_project_sql_statements.SqlQueries.songplays_table_create
)

    create_songs_table = PostgresOperator(
        task_id="create_songs_table",
        postgres_conn_id="redshift",
        sql=final_project_sql_statements.SqlQueries.songs_table_create
    )

    create_staging_events_table = PostgresOperator(
        task_id="create_staging_events_table",
        postgres_conn_id="redshift",
        sql=final_project_sql_statements.SqlQueries.staging_events_table_create
    )

    create_staging_songs_table = PostgresOperator(
        task_id="create_staging_songs_table",
        postgres_conn_id="redshift",
        sql=final_project_sql_statements.SqlQueries.staging_songs_table_create
    )

    create_time_table = PostgresOperator(
        task_id="create_time_table",
        postgres_conn_id="redshift",
        sql=final_project_sql_statements.SqlQueries.time_table_create
    )

    create_users_table = PostgresOperator(
        task_id="create_users_table",
        postgres_conn_id="redshift",
        sql=final_project_sql_statements.SqlQueries.users_table_create
    )

    stage_events_to_redshift = StageToRedshiftOperator(
    task_id='Stage_events',
    table='staging_events',
    redshift_conn_id='redshift',
    aws_credentials_id='aws_credentials',
    s3_bucket='eb-udacity-airflow',
    s3_key="log-data",
    json_option='s3://eb-udacity-airflow/log_json_path.json'
    )

    stage_songs_to_redshift = StageToRedshiftOperator(
    task_id='Stage_songs',
    table='staging_songs',
    redshift_conn_id='redshift',
    aws_credentials_id='aws_credentials',
    s3_bucket='eb-udacity-airflow',
    s3_key="song-data"
    )

    load_songplays_table = LoadFactOperator(
        task_id = 'Load_songplays_fact_table',
        redshift_conn_id = 'redshift',
        table = 'songplays'
    )

    load_user_dimension_table = LoadDimensionOperator(
        task_id='Load_user_dim_table',
        redshift_conn_id = 'redshift',
        table = 'user',
        append = 'True'
    )

    load_song_dimension_table = LoadDimensionOperator(
        task_id='Load_song_dim_table',
        redshift_conn_id = 'redshift',
        table = 'song',
        append = 'True'
    )

    load_artist_dimension_table = LoadDimensionOperator(
        task_id='Load_artist_dim_table',
        redshift_conn_id = 'redshift',
        table = 'artist',
        append = 'True'
    )

    load_time_dimension_table = LoadDimensionOperator(
        task_id='Load_time_dim_table',
        redshift_conn_id = 'redshift',
        table = 'time',
        append = 'True'
    )

    dq_checks=[
        {
            "check_sql": "SELECT COUNT(*) FROM public.songplays",
            "expected_result": 266
        },
        {
            "check_sql": "SELECT COUNT(*) FROM public.users",
            "expected_result": 28
        },
        {
            "check_sql": "SELECT COUNT(*) FROM public.songs",
            "expected_result": 3452
        },
        {
            "check_sql": "SELECT COUNT(*) FROM public.artists",
            "expected_result": 3075
        },
        {
            "check_sql": 'SELECT COUNT(*) FROM public."time"',
            "expected_result": 266
        },
        {
            "check_sql": "SELECT COUNT(*) FROM public.users WHERE userid IS NULL",
            "expected_result": 0
        },
        {
            "check_sql": "SELECT COUNT(*) FROM public.songs WHERE songid IS NULL",
            "expected_result": 0
        }
    ]
    run_quality_checks = DataQualityOperator(
        task_id='Run_data_quality_checks',
        redshift_conn_id = 'redshift',
        dq_checks = dq_checks
    )

    def always_fail():
        raise ValueError("Fail on purpose")

    start_operator >> drop_staging_events_table >> create_staging_events_table >> stage_events_to_redshift >> load_songplays_table
    start_operator >> drop_staging_songs_table >> create_staging_songs_table >> stage_songs_to_redshift >> load_songplays_table
    start_operator >> drop_songplays_table >> create_songplays_table >> load_songplays_table
    start_operator >> drop_songs_table >> create_songs_table
    start_operator >> drop_time_table >> create_time_table
    start_operator >> drop_users_table >> create_users_table
    start_operator >> drop_artists_table >> create_artists_table

    load_songplays_table >> load_artist_dimension_table >> run_quality_checks
    load_songplays_table >> load_song_dimension_table >> run_quality_checks
    load_songplays_table >> load_time_dimension_table >> run_quality_checks
    load_songplays_table >> load_user_dimension_table >> run_quality_checks
final_project_dag = final_project()