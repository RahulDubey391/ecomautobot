from datetime import timedelta
from feast import (
    Entity,
    Field,
    FeatureView,
    FileSource,
)
from feast.types import Float32, Int64

# Entity representing the primary join key
user_entity = Entity(
    name="user_id",
    value_type=Int64,
    description="Unique identifier for end users"
)

# Offline Lakehouse source definition pointing to Parquet
user_lakehouse_source = FileSource(
    name="user_lakehouse_source",
    path="data/user_features.parquet",
    timestamp_field="event_timestamp",
    created_timestamp_column="created_timestamp",
)

# Feature view encapsulating transaction aggregated metrics
user_transaction_feature_view = FeatureView(
    name="user_transaction_features",
    entities=[user_entity],
    ttl=timedelta(days=30),
    schema=[
        Field(name="tx_count_24h", dtype=Int64),
        Field(name="avg_tx_amount_7d", dtype=Float32),
        Field(name="failed_tx_count_24h", dtype=Int64),
        Field(name="risk_score_smoothed", dtype=Float32),
    ],
    online=True,
    source=user_lakehouse_source,
)
