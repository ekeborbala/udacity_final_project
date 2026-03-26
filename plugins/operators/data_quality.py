from airflow.hooks.postgres_hook import PostgresHook
from airflow.models import BaseOperator
from airflow.utils.decorators import apply_defaults


class DataQualityOperator(BaseOperator):

    ui_color = '#89DA59'

    @apply_defaults
    def __init__(self,
                 redshift_conn_id = "",
                 dq_checks = None,
                 *args, **kwargs):

        super(DataQualityOperator, self).__init__(*args, **kwargs)
        self.redshift_conn_id = redshift_conn_id
        self.dq_checks = dq_checks or []

    def execute(self, context):
        redshift = PostgresHook(postgres_conn_id = self.redshift_conn_id)
        self.log.info(f"Starting quality checks")
        for check in self.dq_checks:
            check_sql = check["check_sql"]
            expected_result = check["expected_result"]

            self.log.info(f"Running check: {check_sql}")
            records = redshift.get_records(check_sql)

            if len(records) < 1 or len(records[0]) < 1:
                raise ValueError(f"Data quality check failed. Query returned no results: {check_sql}")

            actual_result = records[0][0]

            if actual_result != expected_result:
                raise ValueError(
                    f"Data quality check failed. Query: {check_sql} "
                    f"expected {expected_result}, got {actual_result}"
                )

            self.log.info(
                f"Data quality check passed. Query: {check_sql} "
                f"expected {expected_result}, got {actual_result}"
            )

        self.log.info(f"Finished qality checks")

