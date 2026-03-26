from airflow.hooks.postgres_hook import PostgresHook
from airflow.models import BaseOperator
from airflow.utils.decorators import apply_defaults
from udacity.common import final_project_sql_statements


class LoadDimensionOperator(BaseOperator):

    ui_color = '#80BD9E'

    @apply_defaults
    def __init__(self,
                 redshift_conn_id = "",
                 table = "",
                 append = True,
                 *args, **kwargs):

        super(LoadDimensionOperator, self).__init__(*args, **kwargs)
        self.redshift_conn_id = redshift_conn_id
        self.table = table
        self.append = append

    def execute(self, context):
        redshift = PostgresHook(postgres_conn_id = self.redshift_conn_id)
        self.log.info(f"Inserting data into {self.table}...")
        sql = ""
        if not self.append:
            redshift.run(f"delete from {self.table}")
        if self.table=='user':
            sql = final_project_sql_statements.SqlQueries.user_table_insert
        if self.table=='song':
            sql = final_project_sql_statements.SqlQueries.song_table_insert
        if self.table=='artist':
            sql = final_project_sql_statements.SqlQueries.artist_table_insert
        if self.table=='time':
            sql = final_project_sql_statements.SqlQueries.time_table_insert
        self.log.info(f"Executing {sql}...")
        redshift.run(sql)
        self.log.info(f"Finished inserting data into {self.table}")
