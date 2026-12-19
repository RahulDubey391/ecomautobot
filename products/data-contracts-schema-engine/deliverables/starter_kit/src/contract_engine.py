from __future__ import annotations
import yaml
from enum import Enum
from typing import Any, Dict, List, Optional, Tuple
from pydantic import BaseModel, Field, ValidationError

class CompatibilityMode(str, Enum):
    BACKWARD = "BACKWARD"
    FORWARD = "FORWARD"
    FULL = "FULL"
    NONE = "NONE"

class FieldConstraints(BaseModel):
    minimum: Optional[float] = None
    maximum: Optional[float] = None
    pattern: Optional[str] = None
    enum: Optional[List[Any]] = None

class ContractField(BaseModel):
    name: str
    type: str
    required: bool = False
    description: Optional[str] = None
    constraints: Optional[FieldConstraints] = None

class ContractSchema(BaseModel):
    type: str = "record"
    fields: List[ContractField]

class ContractSLA(BaseModel):
    freshness: Optional[str] = None
    retention: Optional[str] = None

class DataContract(BaseModel):
    contractVersion: str
    dataset: str
    description: Optional[str] = None
    owner: str
    compatibilityMode: CompatibilityMode = CompatibilityMode.BACKWARD
    sla: Optional[ContractSLA] = None
    schema_def: ContractSchema = Field(..., alias="schema")

    @classmethod
    def from_yaml_file(cls, path: str) -> "DataContract":
        with open(path, "r", encoding="utf-8") as f:
            data = yaml.safe_load(f)
        return cls.model_validate(data)

    def get_field_map(self) -> Dict[str, ContractField]:
        return {f.name: f for f in self.schema_def.fields}

class SchemaEvolutionValidator:
    """Validates schema evolution against specified compatibility rules."""

    ALLOWED_TYPE_PROMOTIONS = {
        ("integer", "float"),
        ("integer", "string"),
        ("float", "string"),
    }

    @classmethod
    def check_evolution(cls, base: DataContract, candidate: DataContract) -> List[str]:
        violations: List[str] = []
        mode = candidate.compatibilityMode
        base_fields = base.get_field_map()
        cand_fields = candidate.get_field_map()

        if mode in (CompatibilityMode.BACKWARD, CompatibilityMode.FULL):
            # BACKWARD: Consumers reading with candidate schema must be able to read base events.
            # Adding a new REQUIRED field without default is a breaking change.
            for name, cand_f in cand_fields.items():
                if name not in base_fields and cand_f.required:
                    violations.append(
                        f"Breaking change ({mode}): Added required field '{name}' without default. "
                        f"Old consumers cannot process it."
                    )

            # Deleting an existing field is breaking under BACKWARD compatibility.
            for name, base_f in base_fields.items():
                if name not in cand_fields:
                    violations.append(
                        f"Breaking change ({mode}): Field '{name}' was deleted from contract."
                    )

        if mode in (CompatibilityMode.FORWARD, CompatibilityMode.FULL):
            # FORWARD: Consumers reading with base schema must be able to read candidate events.
            # New fields added to candidate must not break base readers expecting missing fields.
            for name, base_f in base_fields.items():
                if base_f.required and name not in cand_fields:
                    violations.append(
                        f"Breaking change ({mode}): Required field '{name}' was removed in candidate."
                    )

        # Type mutations
        for name, base_f in base_fields.items():
            if name in cand_fields:
                cand_f = cand_fields[name]
                if base_f.type != cand_f.type:
                    pair = (base_f.type, cand_f.type)
                    if pair not in cls.ALLOWED_TYPE_PROMOTIONS:
                        violations.append(
                            f"Incompatible type mutation on field '{name}': "
                            f"'{base_f.type}' -> '{cand_f.type}'."
                        )

                # Nullability relaxation is safe, tightening is breaking
                if not base_f.required and cand_f.required:
                    violations.append(
                        f"Breaking nullability change: Optional field '{name}' was changed to REQUIRED."
                    )

        return violations
