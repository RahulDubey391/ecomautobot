from datafusion import SessionContext, SessionConfig, RuntimeConfig, udf
import pyarrow as pa
import pyarrow.compute as pc
from typing import Dict, Any

def anomaly_score_calc(latency_arr: pa.DoubleArray, payload_arr: pa.Int32Array) -> pa.DoubleArray:
    """Vectorized Arrow-native anomaly calculation UDF."""
    norm_latency = pc.divide(latency_arr, 1000.0)
    norm_payload = pc.divide(pc.cast(payload_arr, pa.float64()), 4096.0)
    score = pc.add(pc.multiply(norm_latency, 0.7), pc.multiply(norm_payload, 0.3))
    return score

class LakehouseEngine:
    def __init__(self, config: Dict[str, Any]):
        session_cfg = SessionConfig()
        session_cfg.set("datafusion.execution.target_partitions", str(config.get("target_partitions", 4)))
        session_cfg.set("datafusion.execution.batch_size", str(config.get("batch_size", 8192)))
        session_cfg.set("datafusion.optimizer.repartition_joins", str(config.get("repartition_joins", True)).lower())
        session_cfg.set("datafusion.optimizer.repartition_aggregations", str(config.get("repartition_aggregations", True)).lower())
        
        runtime = RuntimeConfig()
        self.ctx = SessionContext(session_cfg, runtime)
        self._register_udfs()

    def _register_udfs(self):
        anomaly_udf = udf(
            anomaly_score_calc,
            input_types=[pa.float64(), pa.int32()],
            return_type=pa.float64(),
            volatility="immutable",
            name="calculate_anomaly_score"
        )
        self.ctx.register_udf(anomaly_udf)

    def register_lakehouse_table(self, table_name: str, lakehouse_path: str):
        """Registers a directory of partitioned Parquet files directly into the DataFusion catalog."""
        self.ctx.register_parquet(
            table_name,
            lakehouse_path,
            file_extension=".parquet"
        )

    def execute_sql(self, sql_query: str):
        return self.ctx.sql(sql_query)

    def explain(self, sql_query: str, verbose: bool = False) -> str:
        prefix = "EXPLAIN VERBOSE " if verbose else "EXPLAIN "
        df = self.ctx.sql(prefix + sql_query)
        batches = df.collect()
        lines = []
        for batch in batches:
            for plan_type, plan_desc in zip(batch.column("plan_type").to_pylist(), batch.column("plan").to_pylist()):
                lines.append(f"=== {plan_type} ===\n{plan_desc}\n")
        return "\n".join(lines)
