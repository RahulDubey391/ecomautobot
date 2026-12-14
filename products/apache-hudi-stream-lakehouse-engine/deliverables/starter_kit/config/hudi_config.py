import os

def get_hudi_mor_options(table_name: str, target_base_path: str) -> dict:
    """
    Generates production-grade Apache Hudi Merge-On-Read (MOR) configurations.
    """
    return {
        # Core Lakehouse Options
        "hoodie.table.name": table_name,
        "hoodie.datasource.write.table.type": "MERGE_ON_READ",
        "hoodie.datasource.write.operation": "upsert",
        
        # Key & Partition Fields
        "hoodie.datasource.write.recordkey.field": "order_id",
        "hoodie.datasource.write.partitionpath.field": "region",
        "hoodie.datasource.write.precombine.field": "updated_at",
        "hoodie.datasource.write.keygenerator.class": "org.apache.hudi.keygen.SimpleKeyGenerator",
        
        # Hive & Parquet Metadata Tuning
        "hoodie.datasource.write.hive_style_partitioning": "true",
        
        # Record-Level Indexing (BLOOM / RECORD_INDEX)
        # RECORD_INDEX ensures global uniqueness and ultra-fast lookup across all partitions
        "hoodie.index.type": "RECORD_INDEX",
        "hoodie.metadata.enable": "true",
        "hoodie.metadata.record.index.enable": "true",
        
        # Merge & CDC Handling
        "hoodie.datasource.write.payload.class": "org.apache.hudi.common.model.DefaultHoodieRecordPayload",
        
        # Compaction Policies (Inline compaction triggered every N commits for MOR)
        "hoodie.compact.inline": "true",
        "hoodie.compact.inline.max.delta.commits": "3",
        
        # Clean and archival policies to manage storage footprint
        "hoodie.clean.automatic": "true",
        "hoodie.cleaner.commits.retained": "2",
        "hoodie.keep.min.commits": "4",
        "hoodie.keep.max.commits": "8"
    }
