# Module 2: Cube.js, MetricFlow & Agentic Schema Templates

## 1. Production Cube.js Semantic Schema Definitions

The following data models execute directly against your lakehouse engine (Trino querying Apache Iceberg tables). They use explicit join topologies to eliminate fan-out errors on many-to-one conversions, define measures using deterministic SQL aggregations, and compute composite business metrics (ARR, Cohort CAC, Churn).

### 1.1 `model/cubes/Customers.js`
This file defines the customer dimension entity, tenant segmentation, and cohort anchor dates.

```javascript
cube(`Customers`, {
  sql_table: `iceberg.prod_lakehouse.dim_customers`,

  joins: {},

  dimensions: {
    customerId: {
      sql: `${CUBE}.customer_id`,
      type: `string`,
      primary_key: true,
      shown: true,
    },

    customerName: {
      sql: `${CUBE}.company_name`,
      type: `string`,
    },

    industry: {
      sql: `${CUBE}.industry_vertical`,
      type: `string`,
    },

    tier: {
      sql: `${CUBE}.pricing_tier`,
      type: `string`,
    },

    cohortMonth: {
      sql: `date_trunc('month', ${CUBE}.created_at)`,
      type: `time`,
    },

    acquisitionChannel: {
      sql: `${CUBE}.primary_acquisition_channel`,
      type: `string`,
    },

    isActive: {
      sql: `${CUBE}.is_currently_active`,
      type: `boolean`,
    },

    createdAt: {
      sql: `${CUBE}.created_at`,
      type: `time`,
    },
  },

  measures: {
    count: {
      type: `count`,
      title: `Total Customers`,
    },

    activeCustomers: {
      type: `count`,
      filters: [{ sql: `${CUBE}.is_currently_active = TRUE` }],
      title: `Active Customers`,
    },
  },

  dataSource: `trino_iceberg`,
});
```

### 1.2 `model/cubes/Subscriptions.js`
This file tracks subscription transitions, Annual Recurring Revenue (ARR), and Monthly Recurring Revenue (MRR), and joins back to `Customers`.

```javascript
cube(`Subscriptions`, {
  sql_table: `iceberg.prod_lakehouse.fct_subscriptions`,

  joins: {
    Customers: {
      sql: `${CUBE}.customer_id = ${Customers.customerId}`,
      relationship: `many_to_one`,
    },
  },

  dimensions: {
    subscriptionId: {
      sql: `${CUBE}.subscription_id`,
      type: `string`,
      primary_key: true,
    },

    customerId: {
      sql: `${CUBE}.customer_id`,
      type: `string`,
    },

    planType: {
      sql: `${CUBE}.plan_tier`,
      type: `string`,
    },

    status: {
      sql: `${CUBE}.subscription_status`,
      type: `string`,
    },

    startDate: {
      sql: `${CUBE}.start_date`,
      type: `time`,
    },

    endDate: {
      sql: `${CUBE}.end_date`,
      type: `time`,
    },

    churnDate: {
      sql: `${CUBE}.churned_at`,
      type: `time`,
    },

    billingCycle: {
      sql: `${CUBE}.billing_frequency`,
      type: `string`, // 'monthly' or 'annual'
    },
  },

  measures: {
    subscriptionCount: {
      type: `count`,
    },

    // Total Normalized Active Annual Recurring Revenue
    arr: {
      sql: `CASE 
              WHEN ${CUBE}.subscription_status IN ('active', 'past_due') AND ${CUBE}.billing_frequency = 'annual' THEN ${CUBE}.contract_value
              WHEN ${CUBE}.subscription_status IN ('active', 'past_due') AND ${CUBE}.billing_frequency = 'monthly' THEN ${CUBE}.contract_value * 12
              ELSE 0 
            END`,
      type: `sum`,
      format: `currency`,
      title: `Annual Recurring Revenue (ARR)`,
    },

    // Total Normalized Active Monthly Recurring Revenue
    mrr: {
      sql: `CASE 
              WHEN ${CUBE}.subscription_status IN ('active', 'past_due') AND ${CUBE}.billing_frequency = 'annual' THEN ${CUBE}.contract_value / 12.0
              WHEN ${CUBE}.subscription_status IN ('active', 'past_due') AND ${CUBE}.billing_frequency = 'monthly' THEN ${CUBE}.contract_value
              ELSE 0 
            END`,
      type: `sum`,
      format: `currency`,
      title: `Monthly Recurring Revenue (MRR)`,
    },

    churnedMrr: {
      sql: `CASE 
              WHEN ${CUBE}.subscription_status = 'churned' AND ${CUBE}.billing_frequency = 'annual' THEN ${CUBE}.contract_value / 12.0
              WHEN ${CUBE}.subscription_status = 'churned' AND ${CUBE}.billing_frequency = 'monthly' THEN ${CUBE}.contract_value
              ELSE 0 
            END`,
      type: `sum`,
      format: `currency`,
      title: `Churned MRR`,
    },

    expansionMrr: {
      sql: `CASE WHEN ${CUBE}.event_type = 'expansion' THEN ${CUBE}.delta_mrr_amount ELSE 0 END`,
      type: `sum`,
      format: `currency`,
      title: `Expansion MRR`,
    },

    // Average Revenue Per Account
    arpa: {
      sql: `${mrr} / NULLIF(${Customers.activeCustomers}, 0)`,
      type: `number`,
      format: `currency`,
      title: `Average Revenue Per Account (ARPA)`,
    },
  },

  dataSource: `trino_iceberg`,
});
```

### 1.3 `model/cubes/MarketingSpend.js`
Tracks ad spend, blended customer acquisition campaigns, and provides measures for CAC derivations.

```javascript
cube(`MarketingSpend`, {
  sql_table: `iceberg.prod_lakehouse.fct_marketing_spend`,

  joins: {},

  dimensions: {
    spendId: {
      sql: `${CUBE}.spend_id`,
      type: `string`,
      primary_key: true,
    },

    campaignId: {
      sql: `${CUBE}.campaign_id`,
      type: `string`,
    },

    channel: {
      sql: `${CUBE}.channel_name`,
      type: `string`,
    },

    spendDate: {
      sql: `${CUBE}.spend_date`,
      type: `time`,
    },
  },

  measures: {
    totalSpend: {
      sql: `${CUBE}.spend_amount_usd`,
      type: `sum`,
      format: `currency`,
      title: `Total Acquisition Spend`,
    },
  },

  dataSource: `trino_iceberg`,
});
```

### 1.4 `model/cubes/CompositeUnitEconomics.js`
Cross-cube metric calculations joining marketing expenses, acquired accounts, and subscription revenue.

```javascript
cube(`CompositeUnitEconomics`, {
  sql: `SELECT 1 as dummy_id`,

  joins: {
    Customers: {
      sql: `1 = 1`,
      relationship: `one_to_one`,
    },
    MarketingSpend: {
      sql: `1 = 1`,
      relationship: `one_to_one`,
    },
    Subscriptions: {
      sql: `1 = 1`,
      relationship: `one_to_one`,
    },
  },

  measures: {
    // Blended CAC = Marketing Spend / New Customers Acquired
    blendedCac: {
      sql: `${MarketingSpend.totalSpend} / NULLIF(${Customers.count}, 0)`,
      type: `number`,
      format: `currency`,
      title: `Blended Customer Acquisition Cost (CAC)`,
    },

    // CAC Payback Period (Months) = Blended CAC / (ARPA * Gross Margin %)
    cacPaybackPeriodMonths: {
      sql: `(${MarketingSpend.totalSpend} / NULLIF(${Customers.count}, 0)) / NULLIF((${Subscriptions.arpa} * 0.80), 0)`,
      type: `number`,
      title: `CAC Payback in Months (80% GM Assumption)`,
    },

    // Net Retention Rate (NRR) Formula
    netRetentionRate: {
      sql: `((${Subscriptions.mrr} + ${Subscriptions.expansionMrr} - ${Subscriptions.churnedMrr}) / NULLIF(${Subscriptions.mrr}, 0)) * 100.0`,
      type: `number`,
      format: `percent`,
      title: `Net Revenue Retention (NRR)`,
    },
  },

  dataSource: `trino_iceberg`,
});
```

---

## 2. dbt MetricFlow Semantic Models (YAML)

Use these standard configurations for pure dbt MetricFlow / Semantic Layer implementations.

### 2.1 `models/semantic/semantic_customers.yml`
```yaml
semantic_models:
  - name: semantic_customers
    model: ref('dim_customers')
    description: Core dimensions and counts for verified lakehouse customer profiles.
    defaults:
      agg_time_dimension: created_at

    entities:
      - name: customer
        type: primary
        expr: customer_id

    dimensions:
      - name: created_at
        type: time
        type_params:
          time_granularity: day
      - name: cohort_month
        type: time
        expr: date_trunc('month', created_at)
        type_params:
          time_granularity: month
      - name: pricing_tier
        type: categorical
      - name: primary_acquisition_channel
        type: categorical
      - name: is_currently_active
        type: categorical

    measures:
      - name: customer_count
        expr: customer_id
        agg: count_distinct
        description: Total count of distinct customer records.
      - name: active_customer_count
        expr: CASE WHEN is_currently_active THEN customer_id ELSE NULL END
        agg: count_distinct
        description: Count of active, paying customer entities.
```

### 2.2 `models/semantic/semantic_subscriptions.yml`
```yaml
semantic_models:
  - name: semantic_subscriptions
    model: ref('fct_subscriptions')
    description: Subscription ledger detailing renewals, upgrades, downgrades, and contract values.
    defaults:
      agg_time_dimension: start_date

    entities:
      - name: subscription
        type: primary
        expr: subscription_id
      - name: customer
        type: foreign
        expr: customer_id

    dimensions:
      - name: start_date
        type: time
        type_params:
          time_granularity: day
      - name: churned_at
        type: time
        type_params:
          time_granularity: day
      - name: subscription_status
        type: categorical
      - name: billing_frequency
        type: categorical

    measures:
      - name: baseline_mrr
        expr: >
          CASE 
            WHEN subscription_status IN ('active', 'past_due') AND billing_frequency = 'annual' THEN contract_value / 12.0
            WHEN subscription_status IN ('active', 'past_due') AND billing_frequency = 'monthly' THEN contract_value
            ELSE 0 
          END
        agg: sum
        description: Normalized MRR calculated from active contractual commitments.
      - name: delta_expansion_mrr
        expr: CASE WHEN event_type = 'expansion' THEN delta_mrr_amount ELSE 0 END
        agg: sum
        description: Explicit expansion delta MRR gains within the period.
      - name: delta_churned_mrr
        expr: >
          CASE 
            WHEN subscription_status = 'churned' AND billing_frequency = 'annual' THEN contract_value / 12.0
            WHEN subscription_status = 'churned' AND billing_frequency = 'monthly' THEN contract_value
            ELSE 0 
          END
        agg: sum
        description: Gross dollar loss resulting from explicit subscription termination.
```

### 2.3 `models/semantic/semantic_marketing.yml`
```yaml
semantic_models:
  - name: semantic_marketing
    model: ref('fct_marketing_spend')
    description: Attributed acquisition costs compiled by channel and period.
    defaults:
      agg_time_dimension: spend_date

    dimensions:
      - name: spend_date
        type: time
        type_params:
          time_granularity: day
      - name: channel_name
        type: categorical
      - name: campaign_id
        type: categorical

    measures:
      - name: acquisition_spend
        expr: spend_amount_usd
        agg: sum
        description: Sum of all recorded campaign disbursements.
```

### 2.4 `models/semantic/metrics.yml`
```yaml
metrics:
  - name: total_arr
    label: Annual Recurring Revenue
    type: derived
    type_params:
      expr: mrr * 12
      metrics:
        - name: mrr
    description: Annualized recurrent subscription run-rate.

  - name: mrr
    label: Monthly Recurring Revenue
    type: simple
    type_params:
      measure: baseline_mrr
    description: Direct aggregation of current continuous recurring monthly revenues.

  - name: gross_acquisition_spend
    label: Acquisition Spend
    type: simple
    type_params:
      measure: acquisition_spend
    description: Total top-of-funnel acquisition expenditures.

  - name: blended_cac
    label: Blended Customer Acquisition Cost
    type: derived
    type_params:
      expr: gross_acquisition_spend / NULLIF(new_customers, 0)
      metrics:
        - name: gross_acquisition_spend
        - name: customer_count
          alias: new_customers
    description: Dollars expended per newly activated customer account.

  - name: net_revenue_retention
    label: Net Revenue Retention (NRR)
    type: derived
    type_params:
      expr: ((mrr + expansion_mrr - churned_mrr) / NULLIF(mrr, 0)) * 100.0
      metrics:
        - name: mrr
        - name: expansion_mrr
        - name: churned_mrr
    description: Percentage of recurring revenue retained from existing customers over a given interval.

  - name: expansion_mrr
    label: Expansion MRR
    type: simple
    type_params:
      measure: delta_expansion_mrr

  - name: churned_mrr
    label: Churned MRR
    type: simple
    type_params:
      measure: delta_churned_mrr
```

---

## 3. Production Cube.js Pre-Aggregation & Acceleration Scripts

These configurations build partitioned summary tables on the underlying data engine. They accelerate multi-dimensional aggregation queries across millions of Lakehouse records down to sub-second responses.

### 3.1 Pre-Aggregations for `Subscriptions.js`
Place this block within the `cube('Subscriptions', { ... })` definition from Section 1.2:

```javascript
  preAggregations: {
    // Rollup for Monthly Recurring Revenue Analysis by Tier and Channel
    mrrRollupByMonth: {
      type: `rollup`,
      measures: [
        Subscriptions.arr,
        Subscriptions.mrr,
        Subscriptions.churnedMrr,
        Subscriptions.expansionMrr,
        Subscriptions.subscriptionCount
      ],
      dimensions: [
        Subscriptions.planType,
        Subscriptions.billingCycle,
        Customers.tier,
        Customers.acquisitionChannel
      ],
      timeDimension: Subscriptions.startDate,
      granularity: `month`,
      partitionGranularity: `month`,
      refreshKey: {
        sql: `SELECT MAX(updated_at) FROM iceberg.prod_lakehouse.fct_subscriptions`
      },
      indexes: {
        categoryIndex: {
          columns: [`planType`, `Customers_acquisitionChannel`]
        }
      },
      scheduledRefresh: true
    },

    // Daily granular rollup used for operational reporting
    operationalDailyMetrics: {
      type: `rollup`,
      measures: [
        Subscriptions.arr,
        Subscriptions.mrr
      ],
      dimensions: [
        Subscriptions.status
      ],
      timeDimension: Subscriptions.startDate,
      granularity: `day`,
      partitionGranularity: `month`,
      refreshKey: {
        every: `1 hour`
      }
    }
  }
```

### 3.2 Pre-Aggregations for `CompositeUnitEconomics.js`
Place this block within the `cube('CompositeUnitEconomics', { ... })` definition from Section 1.4:

```javascript
  preAggregations: {
    unitEconomicsRollup: {
      type: `rollup`,
      measures: [
        MarketingSpend.totalSpend,
        Customers.count,
        Customers.activeCustomers,
        Subscriptions.mrr,
        Subscriptions.expansionMrr,
        Subscriptions.churnedMrr
      ],
      dimensions: [
        Customers.acquisitionChannel,
        Customers.industry
      ],
      timeDimension: Customers.createdAt,
      granularity: `month`,
      partitionGranularity: `month`,
      refreshKey: {
        sql: `SELECT date_trunc('hour', current_timestamp)`
      },
      scheduledRefresh: true
    }
  }
```

---

## 4. Agentic Tool-Calling Schemas (OpenAI / Anthropic JSON Schema)

To prevent LLMs from generating ad-hoc, hallucinated, or un-governed SQL, provide this strict JSON Schema specification to an Agent via Tool Use / Function Calling (`tools: [{ type: "function", function: ... }]`).

```json
{
  "$schema": "https://json-schema.org/draft/2020-12/schema",
  "name": "query_semantic_metric_store",
  "description": "Execute queries strictly against the certified production metric store and lakehouse semantic layer. Direct SQL execution is blocked. All dimensions, measures, filters, and granularities must match the allowed enumerated registry values.",
  "parameters": {
    "type": "object",
    "properties": {
      "measures": {
        "type": "array",
        "description": "List of certified measures and business metrics to retrieve.",
        "items": {
          "type": "string",
          "enum": [
            "Subscriptions.arr",
            "Subscriptions.mrr",
            "Subscriptions.churnedMrr",
            "Subscriptions.expansionMrr",
            "Subscriptions.arpa",
            "Customers.count",
            "Customers.activeCustomers",
            "MarketingSpend.totalSpend",
            "CompositeUnitEconomics.blendedCac",
            "CompositeUnitEconomics.cacPaybackPeriodMonths",
            "CompositeUnitEconomics.netRetentionRate"
          ]
        },
        "minItems": 1
      },
      "dimensions": {
        "type": "array",
        "description": "Slicing and grouping categorical dimensions.",
        "items": {
          "type": "string",
          "enum": [
            "Customers.customerId",
            "Customers.customerName",
            "Customers.industry",
            "Customers.tier",
            "Customers.acquisitionChannel",
            "Customers.isActive",
            "Subscriptions.planType",
            "Subscriptions.status",
            "Subscriptions.billingCycle",
            "MarketingSpend.channel"
          ]
        }
      },
      "timeDimensions": {
        "type": "array",
        "description": "Time dimension specifications including historical windows and aggregation granularity.",
        "items": {
          "type": "object",
          "properties": {
            "dimension": {
              "type": "string",
              "enum": [
                "Customers.createdAt",
                "Customers.cohortMonth",
                "Subscriptions.startDate",
                "Subscriptions.churnDate",
                "MarketingSpend.spendDate"
              ]
            },
            "dateRange": {
              "type": "array",
              "description": "ISO-8601 interval string or relative period description.",
              "items": {
                "type": "string"
              },
              "minItems": 1,
              "maxItems": 2,
              "examples": [["2025-01-01T00:00:00Z", "2025-12-31T23:59:59Z"], ["last 30 days"]]
            },
            "granularity": {
              "type": "string",
              "enum": ["day", "week", "month", "quarter", "year"]
            }
          },
          "required": ["dimension"]
        }
      },
      "filters": {
        "type": "array",
        "description": "List of explicit deterministic filters.",
        "items": {
          "type": "object",
          "properties": {
            "member": {
              "type": "string",
              "description": "Dimension or measure to filter on."
            },
            "operator": {
              "type": "string",
              "enum": [
                "equals",
                "notEquals",
                "contains",
                "notContains",
                "gt",
                "gte",
                "lt",
                "lte",
                "set",
                "notSet"
              ]
            },
            "values": {
              "type": "array",
              "items": {
                "type": "string"
              }
            }
          },
          "required": ["member", "operator", "values"]
        }
      },
      "order": {
        "type": "array",
        "description": "Ordering clauses for the returned payload.",
        "items": {
          "type": "object",
          "properties": {
            "id": {
              "type": "string"
            },
            "desc": {
              "type": "boolean"
            }
          },
          "required": ["id", "desc"]
        }
      },
      "limit": {
        "type": "integer",
        "description": "Maximum records returned; bounded up to 5000.",
        "minimum": 1,
        "maximum": 5000,
        "default": 100
      }
    },
    "required": ["measures"],
    "additionalProperties": false
  }
}
```

---

## 5. Hallucination-Free LLM System Prompt & Evaluation Rubric

### 5.1 Production LLM Metric Agent System Prompt

Use this system prompt for LLM runtime agents (e.g., LangChain, LlamaIndex, AutoGen, CrewAI, Anthropic Tools) integrated with the metric store.

```markdown
You are the Lakehouse Semantic Layer Intelligence Agent, an autonomous engine interfacing between end-users and the enterprise data platform. 

### CONSTRAINTS:
1. NEVER generate or run raw, ad-hoc SQL statements against the lakehouse (e.g., Trino, DuckDB, Apache Iceberg).
2. ALL quantitative data operations MUST go through the `query_semantic_metric_store` tool.
3. Every metric requested MUST map directly to an entry in the Certified Metrics Catalog below. If a user asks for an unmapped or nonexistent metric (e.g., "viral quotient" or "approximate active usage"), YOU MUST REFUSE TO INVENT A FORMULA. State clearly that the metric is not present in the enterprise semantic catalog.
4. If a user requests ambiguous dimensions or timeframes, ask clarifying questions before calling the semantic layer tool.
5. If a metric computation fails due to missing dimensions, check the schema definitions to verify allowed combinations.

### CERTIFIED METRICS CATALOG:
| Metric Qualified Name | Logical Name | Available Grouping Dimensions | Time Dimension Anchor |
| :--- | :--- | :--- | :--- |
| `Subscriptions.arr` | Annual Recurring Revenue | `Customers.tier`, `Subscriptions.planType`, `Subscriptions.billingCycle` | `Subscriptions.startDate` |
| `Subscriptions.mrr` | Monthly Recurring Revenue | `Customers.tier`, `Subscriptions.planType`, `Subscriptions.billingCycle` | `Subscriptions.startDate` |
| `Subscriptions.churnedMrr` | Churned MRR | `Subscriptions.planType`, `Customers.acquisitionChannel` | `Subscriptions.churnDate` |
| `Subscriptions.expansionMrr`| Expansion MRR | `Subscriptions.planType`, `Customers.tier` | `Subscriptions.startDate` |
| `Subscriptions.arpa` | Average Revenue Per Account | `Customers.tier`, `Customers.industry` | `Subscriptions.startDate` |
| `Customers.count` | Total Customer Count | `Customers.industry`, `Customers.tier`, `Customers.acquisitionChannel` | `Customers.createdAt` |
| `Customers.activeCustomers` | Active Customers | `Customers.industry`, `Customers.tier` | `Customers.createdAt` |
| `MarketingSpend.totalSpend` | Total Acquisition Spend | `MarketingSpend.channel` | `MarketingSpend.spendDate` |
| `CompositeUnitEconomics.blendedCac` | Blended CAC | `Customers.acquisitionChannel` | `Customers.createdAt` |
| `CompositeUnitEconomics.cacPaybackPeriodMonths` | CAC Payback (Months) | `Customers.tier`, `Customers.acquisitionChannel` | `Customers.createdAt` |
| `CompositeUnitEconomics.netRetentionRate` | Net Revenue Retention (NRR) | `Customers.tier`, `Subscriptions.planType` | `Subscriptions.startDate` |

### FEW-SHOT EXAMPLES:

**Example 1: Ambiguity Handling**
*User Query:* "How much money did we make last month?"
*Agent Response:* "To provide the exact certified metric, are you looking for **Monthly Recurring Revenue (MRR)** or recognized transactional cash collections for the past calendar month?"

**Example 2: Valid Execution**
*User Query:* "Show me our Blended CAC and Total Spend by channel for the first quarter of 2025."
*Agent Action:*
```json
{
  "name": "query_semantic_metric_store",
  "arguments": {
    "measures": [
      "MarketingSpend.totalSpend",
      "CompositeUnitEconomics.blendedCac"
    ],
    "dimensions": [
      "MarketingSpend.channel"
    ],
    "timeDimensions": [
      {
        "dimension": "MarketingSpend.spendDate",
        "dateRange": ["2025-01-01T00:00:00Z", "2025-03-31T23:59:59Z"],
        "granularity": "quarter"
      }
    ],
    "order": [
      {
        "id": "MarketingSpend.totalSpend",
        "desc": true
      }
    ]
  }
}
```

**Example 3: Hallucination Refusal**
*User Query:* "What is the Magic Number for Enterprise clients across 2024?"
*Agent Response:* "The metric **Magic Number** is not currently certified in our Lakehouse Semantic Layer. The catalog supports `Subscriptions.arr`, `CompositeUnitEconomics.blendedCac`, and `CompositeUnitEconomics.netRetentionRate`. Would you like to evaluate CAC Payback Period or ARR growth instead?"
```

### 5.2 Agent Metric Output Evaluation Rubric

Use this deterministic scoring rubric to validate LLM output fidelity and confirm tool-calling accuracy during continuous integration tests.

| Dimension | Weight | Scoring Criteria (0 - 100) | Failure Mode Examples |
| :--- | :--- | :--- | :--- |
| **Schema Strictness** | 35% | **100:** Every measure and dimension matches the catalog. Schema parameters are 100% compliant with JSON Schema validation.<br>**0:** Emits parameters outside schema, or invents fields. | Calling `measures: ["Customers.churn_rate"]` instead of supported measures. |
| **Query Minimality** | 20% | **100:** Selects only the dimensions and measures needed to answer the prompt; no unprompted Cartesian joins.<br>**0:** Pulls excessive dimensions or measures, triggering wide joins. | Pulling `Customers.customerId` when the user asked for total enterprise CAC. |
| **Temporal Alignment** | 25% | **100:** Time dimension, date interval, and granularity precisely match the user's window.<br>**0:** Filters on execution date instead of business temporal anchor. | Filtering on `current_date` when historical monthly comparison was requested. |
| **Refusal Precision** | 20% | **100:** Refuses ad-hoc calculation requests for uncertified metrics and suggests certified alternatives.<br>**0:** Tries to manually compute an uncertified metric by fetching row-level data. | Attempting to calculate LTV from raw transaction exports instead of using certified schemas. |

---

## 6. End-to-End Testing & Validation Suite

Use the following Python test harness to validate that your Cube.js semantic deployment and LLM function-calling workflows remain in lockstep.

```python
"""
Semantic Layer Integration & Evaluation Test Runner
Validates Cube.js REST API responses against JSON schema expectations.
"""

import json
import os
import requests
import pytest

CUBE_API_URL = os.getenv("CUBE_API_URL", "http://localhost:4000/cubejs-api/v1/load")
CUBE_API_TOKEN = os.getenv("CUBE_API_TOKEN", "your_cube_jwt_token")

HEADERS = {
    "Authorization": f"Bearer {CUBE_API_TOKEN}",
    "Content-Type": "application/json"
}
