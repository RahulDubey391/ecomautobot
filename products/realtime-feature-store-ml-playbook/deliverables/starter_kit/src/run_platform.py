import os
import time
from datetime import datetime, timezone, timedelta
import pandas as pd
from feast import FeatureStore
from tabulate import tabulate

def ensure_directories():
    os.makedirs("data", exist_ok=True)

def generate_offline_lakehouse_data():
    """Generates timestamped user profile & transaction features representing lakehouse snapshots."""
    print("\n[1/4] Generating Lakehouse parquet feature store snapshots...")
    
    base_time = datetime(2025, 1, 1, 0, 0, 0, tzinfo=timezone.utc)
    records = []
    
    # Generate timeline updates for users to test AS-OF joins
    user_ids = [1001, 1002, 1003, 1004, 1005]
    
    for user_id in user_ids:
        # State 1: Day 1
        records.append({
            "user_id": user_id,
            "tx_count_24h": 2,
            "avg_tx_amount_7d": 45.5,
            "failed_tx_count_24h": 0,
            "risk_score_smoothed": 0.08,
            "event_timestamp": base_time + timedelta(days=1),
            "created_timestamp": base_time + timedelta(days=1),
        })
        # State 2: Day 5 (Increased activity)
        records.append({
            "user_id": user_id,
            "tx_count_24h": 15,
            "avg_tx_amount_7d": 180.25,
            "failed_tx_count_24h": 1 if user_id % 2 == 0 else 0,
            "risk_score_smoothed": 0.35 if user_id % 2 == 0 else 0.12,
            "event_timestamp": base_time + timedelta(days=5),
            "created_timestamp": base_time + timedelta(days=5),
        })
        # State 3: Day 10 (Current latest state)
        records.append({
            "user_id": user_id,
            "tx_count_24h": 22,
            "avg_tx_amount_7d": 230.10,
            "failed_tx_count_24h": 3 if user_id == 1002 else 0,
            "risk_score_smoothed": 0.82 if user_id == 1002 else 0.18,
            "event_timestamp": base_time + timedelta(days=10),
            "created_timestamp": base_time + timedelta(days=10),
        })

    df = pd.DataFrame(records)
    output_file = "data/user_features.parquet"
    df.to_parquet(output_file, index=False)
    print(f"  -> Created {len(df)} feature records in {output_file}")
    return df

def demonstrate_point_in_time_join(store: FeatureStore):
    """Performs AS-OF historical join to prevent training-serving data leakage."""
    print("\n[2/4] Executing Point-in-Time (AS-OF) Offline Historical Join...")
    
    # Observation target table (e.g. historical fraud labels at specific past moments)
    entity_df = pd.DataFrame({
        "user_id": [1001, 1002, 1002],
        "event_timestamp": [
            # Day 3: should match Day 1 state (before Day 5 state occurred)
            datetime(2025, 1, 4, 12, 0, 0, tzinfo=timezone.utc),
            # Day 6: should match Day 5 state (before Day 10 state occurred)
            datetime(2025, 1, 7, 10, 0, 0, tzinfo=timezone.utc),
            # Day 11: should match Day 10 state
            datetime(2025, 1, 12, 9, 30, 0, tzinfo=timezone.utc),
        ],
        "label_fraud": [0, 1, 1]
    })
    
    features_to_fetch = [
        "user_transaction_features:tx_count_24h",
        "user_transaction_features:avg_tx_amount_7d",
        "user_transaction_features:risk_score_smoothed",
    ]
    
    training_data = store.get_historical_features(
        entity_df=entity_df,
        features=features_to_fetch,
    ).to_df()
    
    print("Historical Feature Join Results (Zero Target Leakage):")
    print(tabulate(training_data, headers='keys', tablefmt='psql', showindex=False))

def materialize_to_redis(store: FeatureStore):
    """Pushes latest feature states into Redis for low-latency serving."""
    print("\n[3/4] Materializing lakehouse offline records into Redis Online Store...")
    start_date = datetime(2025, 1, 1, 0, 0, 0, tzinfo=timezone.utc)
    end_date = datetime.now(timezone.utc)
    
    store.materialize(start_date=start_date, end_date=end_date)
    print(f"  -> Materialization completed successfully for time range [{start_date} to {end_date}].")

def serve_online_features(store: FeatureStore):
    """Fetches real-time feature vectors from Redis with latency benchmarking."""
    print("\n[4/4] Serving online feature vectors with sub-millisecond retrieval...")
    
    entity_rows = [
        {"user_id": 1001},
        {"user_id": 1002},
        {"user_id": 1005},
    ]
    
    features_to_fetch = [
        "user_transaction_features:tx_count_24h",
        "user_transaction_features:avg_tx_amount_7d",
        "user_transaction_features:failed_tx_count_24h",
        "user_transaction_features:risk_score_smoothed",
    ]
    
    # Warm-up
    _ = store.get_online_features(entity_rows=entity_rows[:1], features=features_to_fetch)
    
    # Timed benchmark
    latencies = []
    for _ in range(50):
        t0 = time.perf_counter()
        response = store.get_online_features(
            entity_rows=entity_rows,
            features=features_to_fetch
        )
        latencies.append((time.perf_counter() - t0) * 1000.0) # ms
        
    avg_latency = sum(latencies) / len(latencies)
    min_latency = min(latencies)
    p95_latency = sorted(latencies)[int(0.95 * len(latencies))]
    
    print(f"Serving Performance over 50 batches: Min={min_latency:.2f}ms | Avg={avg_latency:.2f}ms | p95={p95_latency:.2f}ms")
    print("Sample Online Feature Vectors from Redis:")
    feature_dict = response.to_dict()
    print(tabulate(pd.DataFrame(feature_dict), headers='keys', tablefmt='psql', showindex=False))

def main():
    ensure_directories()
    generate_offline_lakehouse_data()
    
    store = FeatureStore(repo_path="feature_store")
    
    demonstrate_point_in_time_join(store)
    materialize_to_redis(store)
    serve_online_features(store)
    print("\nAll platform feature store workflows completed successfully.")

if __name__ == "__main__":
    main()
