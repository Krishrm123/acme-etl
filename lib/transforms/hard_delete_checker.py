"""Detect hard-deleted rows in source that still exist in target."""

class HardDeleteChecker:
    def __init__(self, source_schema: str, target_dataset: str):
        self.source_schema = source_schema
        self.target_dataset = target_dataset
    
    def reconcile(self, table_name: str) -> int:
        # Compare source IDs vs target IDs
        # Delete from target where ID not in source
        return 0
