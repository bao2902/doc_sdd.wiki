# Architecture

<img alt="image" src="https://github.com/user-attachments/assets/0a049509-0312-492c-9ad5-df22e87f12dd" />

# Concepts

## Spec-Driven Development (SDD)

Spec-Driven Development (SDD) is a software engineering and architecture methodology where a structured, machine-readable specification (often written in YAML or JSON) serves as the single source of truth to automatically drive, generate, and govern downstream artifacts—such as code, infrastructure, API contracts, database schemas, and documentation.
* Rather than manually writing and maintaining identical logic, schema definitions, or models across multiple tools and languages, developers define what the system should look like in a central spec, and compilation scripts or engines automate how it is built.

**Core Pillars of SDD**
1. Single Source of Truth
* All structural requirements—data types, field names, environment variables, validation rules, and transformation logic—are defined once in a central specification file.
2. Automated Code Generation
* Template engines (such as Jinja2, Mustache, or custom CLI generators) parse the spec and build deployment artifacts automatically.
3. Multi-Stack Synchronization
* Because multiple downstream layers are compiled from the exact same spec, changes made to the spec propagate uniformly across all layers (e.g., Python code, SQL DDLs, and Terraform configurations).

## Jinja2

Jinja2 is a popular, fast, and feature-rich templating engine for Python. It allows you to create static text files (such as HTML, SQL, Python, YAML, or Markdown) dynamically by injecting variables, applying logic (like loops and conditionals), and using custom formatting tools directly inside predefined template files.
* Instead of hardcoding values into your files or writing complex string concatenations in Python, Jinja2 lets you define a standard blueprint containing static text alongside dynamic markers. At runtime, Jinja2 evaluates these markers using a data context (like a Python dictionary or loaded YAML file) and outputs the rendered text file.

# Use Spec-Driven Development for AWS Glue PySpark ETL Job, Snowflake DDL, and Terraform IaC

## File Structure

```text
sdd_3/
├── dist/                          # Generated Build Output Directory
│   ├── glue_job.py                # Compiled AWS Glue PySpark ETL script
│   ├── main.tf                    # Compiled Terraform IaC configuration
│   └── snowflake_setup.sql        # Compiled Snowflake SQL DDL script
├── templates/                     # Jinja2 Blueprints Directory
│   ├── glue_script.j2             # Jinja2 template for AWS Glue ETL job
│   ├── snowflake_ddl.j2           # Jinja2 template for Snowflake DDL
│   └── terraform_main.j2          # Jinja2 template for Terraform IaC
├── compile_all.py                 # Jinja2 compilation engine script
└── pipeline_spec.yaml             # Single Source of Truth configuration
```

**Component Explanation**

```text
                     +---------------------+
                     | pipeline_spec.yaml  | (Single Source of Truth)
                     +----------+----------+
                                |
                                v
                     +---------------------+
                     |   compile_all.py    | (Jinja2 Generator Engine)
                     +----------+----------+
                                |
        +-----------------------+-----------------------+
        |                       |                       |
        v                       v                       v
+---------------+       +---------------+       +---------------+
| glue_script.j2|       |snowflake_ddl.j2|      |terraform_main.j2| (Templates)
+-------+-------+       +-------+-------+       +-------+-------+
        |                       |                       |
        v                       v                       v
+---------------+       +---------------+       +---------------+
|  glue_job.py  |       |snowflake_setup|       |    main.tf    | (Generated Dist)
|   (Python)    |       |     .sql      |       |  (Terraform)  |
+---------------+       +---------------+       +---------------+
```

## Input / Metadata Specification

Acts as the single source of truth defining pipeline names, AWS bucket paths, Snowflake database target schemas, table structures, and transformation rules.

sdd_3\pipeline_spec.yaml

```yml
pipeline:
  name: "stg_orders_pipeline"
  environment: "dev"

aws:
  s3_bucket: "my-company-data-lake-dev"
  s3_script_key: "scripts/stg_orders_pipeline.py"
  s3_target_path: "s3://my-company-data-lake-dev/curated/orders/"

snowflake:
  database: "ANALYTICS_DEV"
  schema: "STAGING"
  table_name: "STG_ORDERS"

schema:
  - name: "order_id"
    type: "string"
    sf_type: "VARCHAR(50)"
  - name: "customer_id"
    type: "string"
    sf_type: "VARCHAR(50)"
  - name: "amount"
    type: "double"
    sf_type: "NUMBER(38,2)"
  - name: "status"
    type: "string"
    sf_type: "VARCHAR(20)"
  - name: "processed_at"
    type: "timestamp"
    sf_type: "TIMESTAMP_NTZ"

transformations:
  - type: "filter"
    condition: "status != 'CANCELLED' AND amount > 0"
  - type: "add_timestamp"
    name: "processed_at"
```

## Blueprints

Contains Jinja2 template files (.j2) embedded with placeholders and loops:
templates\
* glue_script.j2: Blueprint for AWS Glue PySpark ETL jobs.   
* snowflake_ddl.j2: Blueprint for Snowflake database table DDL statements.   
* terraform_main.j2: Blueprint for Infrastructure-as-Code (IaC) resource definitions.

### Snowflake DDL Blueprint

sdd_3\templates\snowflake_ddl.j2

```sql
-- Snowflake Target Table DDL Definition
CREATE DATABASE IF NOT EXISTS {{ snowflake.database }};
CREATE SCHEMA IF NOT EXISTS {{ snowflake.database }}.{{ snowflake.schema }};

CREATE TRANSIENT TABLE IF NOT EXISTS {{ snowflake.database }}.{{ snowflake.schema }}.{{ snowflake.table_name }} (
{% for col in schema %}
    {{ col.name | upper }} {{ col.sf_type }}{% if not loop.last %},{% endif %}

{% endfor %}
)
COMMENT = 'Table auto-generated via Spec-Driven Development (SDD) for {{ pipeline.name }}';
```

### AWS Glue PySpark ETL Job Blueprint

sdd_3\templates\glue_script.j2

```py
import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.sql import functions as F

args = getResolvedOptions(sys.argv, ['JOB_NAME'])
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args['JOB_NAME'], args)

# Load Source
df = spark.read.format("parquet").load("s3://{{ aws.s3_bucket }}/raw/orders/")

# Transformations
{% for transform in transformations %}
{% if transform.type == 'filter' %}
df = df.filter("{{ transform.condition }}")
{% elif transform.type == 'add_timestamp' %}
df = df.withColumn("{{ transform.name }}", F.current_timestamp())
{% endif %}
{% endfor %}

# Enforce Schema
df_final = df.select(
{% for col in schema %}
    F.col("{{ col.name }}").cast("{{ col.type }}"){% if not loop.last %},{% endif %}

{% endfor %}
)

# Load Target
df_final.write.mode("overwrite").parquet("{{ aws.s3_target_path }}")

job.commit()
```

### Terraform IaC Blueprint

sdd_3\templates\terraform_main.j2

```tf
# AWS Glue Job Infrastructure
resource "aws_glue_job" "pipeline_job" {
  name     = "{{ pipeline.name }}"
  role_arn = "arn:aws:iam::123456789012:role/AWSGlueServiceRole"

  command {
    script_location = "s3://{{ aws.s3_bucket }}/{{ aws.s3_script_key }}"
    python_version  = "3"
  }

  default_arguments = {
    "--enable-metrics" = "true"
    "--job-language"    = "python"
  }

  glue_version = "4.0"
  worker_type  = "G.1X"
  number_of_workers = 2
}

# Snowflake Infrastructure via Terraform Provider
resource "snowflake_table" "target_table" {
  database = "{{ snowflake.database }}"
  schema   = "{{ snowflake.schema }}"
  name     = "{{ snowflake.table_name }}"

{% for col in schema %}
  column {
    name = "{{ col.name | upper }}"
    type = "{{ col.sf_type }}"
  }
{% endfor %}
}
```

## Compilation Engine

The orchestration script that reads pipeline_spec.yaml, passes its parameters into each Jinja2 template in templates/, and renders the compiled code.

sdd_3\compile_all.py

```py
from pathlib import Path
import yaml
from jinja2 import Environment, FileSystemLoader, StrictUndefined

def compile_sdd_pipeline():
    # Anchor paths to the directory containing compile_all.py
    base_dir = Path(__file__).resolve().parent
    
    spec_path = base_dir / "pipeline_spec.yaml"
    template_dir = base_dir / "templates"
    output_dir = base_dir / "dist"
    output_dir.mkdir(exist_ok=True)

    # 1. Parse YAML Spec
    with open(spec_path, "r", encoding="utf-8") as f:
        spec = yaml.safe_load(f)

    # 2. Setup Jinja2 Engine
    env = Environment(
        loader=FileSystemLoader(template_dir),
        undefined=StrictUndefined,
        trim_blocks=True,
        lstrip_blocks=True
    )

    # 3. Map Templates to Output File Targets
    generation_targets = {
        "glue_script.j2": output_dir / "glue_job.py",
        "snowflake_ddl.j2": output_dir / "snowflake_setup.sql",
        "terraform_main.j2": output_dir / "main.tf",
    }

    # 4. Render All Target Artifacts
    for template_name, output_file in generation_targets.items():
        template = env.get_template(template_name)
        rendered_content = template.render(**spec)
        
        with open(output_file, "w", encoding="utf-8") as f:
            f.write(rendered_content)
        print(f"Generated: {output_file}")

if __name__ == "__main__":
    compile_sdd_pipeline()
```

### Run Compilation

```log
PS D:\Bao\sdd_project> & C:\Users\baovietnguyen\AppData\Local\Python\pythoncore-3.14-64\python.exe d:/Bao/sdd_project/sdd_3/compile_all.py
Generated: D:\Bao\sdd_project\sdd_3\dist\glue_job.py
Generated: D:\Bao\sdd_project\sdd_3\dist\snowflake_setup.sql
Generated: D:\Bao\sdd_project\sdd_3\dist\main.tf
```

## Output Build Directory

Holds the generated, executable deployment artifacts output by compile_all.py:
dist/
* glue_job.py: Python script ready to run in AWS Glue.   
* snowflake_setup.sql: SQL DDL ready to execute on Snowflake.   
* main.tf: Terraform configuration ready to run via terraform apply. 

### Snowflake DDL Output

sdd_3\dist\snowflake_setup.sql
```sql
-- Snowflake Target Table DDL Definition
CREATE DATABASE IF NOT EXISTS ANALYTICS_DEV;
CREATE SCHEMA IF NOT EXISTS ANALYTICS_DEV.STAGING;

CREATE TRANSIENT TABLE IF NOT EXISTS ANALYTICS_DEV.STAGING.STG_ORDERS (
    ORDER_ID VARCHAR(50),
    CUSTOMER_ID VARCHAR(50),
    AMOUNT NUMBER(38,2),
    STATUS VARCHAR(20),
    PROCESSED_AT TIMESTAMP_NTZ
)
COMMENT = 'Table auto-generated via Spec-Driven Development (SDD) for stg_orders_pipeline';
```

### AWS Glue PySpark ETL Job Output

sdd_3\dist\glue_job.py
```py
import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.sql import functions as F

args = getResolvedOptions(sys.argv, ['JOB_NAME'])
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args['JOB_NAME'], args)

# Load Source
df = spark.read.format("parquet").load("s3://my-company-data-lake-dev/raw/orders/")

# Transformations
df = df.filter("status != 'CANCELLED' AND amount > 0")
df = df.withColumn("processed_at", F.current_timestamp())

# Enforce Schema
df_final = df.select(
    F.col("order_id").cast("string"),
    F.col("customer_id").cast("string"),
    F.col("amount").cast("double"),
    F.col("status").cast("string"),
    F.col("processed_at").cast("timestamp")
)

# Load Target
df_final.write.mode("overwrite").parquet("s3://my-company-data-lake-dev/curated/orders/")

job.commit()
```

### Terraform IaC Output

sdd_3\dist\main.tf
```tf
# AWS Glue Job Infrastructure
resource "aws_glue_job" "pipeline_job" {
  name     = "stg_orders_pipeline"
  role_arn = "arn:aws:iam::123456789012:role/AWSGlueServiceRole"

  command {
    script_location = "s3://my-company-data-lake-dev/scripts/stg_orders_pipeline.py"
    python_version  = "3"
  }

  default_arguments = {
    "--enable-metrics" = "true"
    "--job-language"    = "python"
  }

  glue_version = "4.0"
  worker_type  = "G.1X"
  number_of_workers = 2
}

# Snowflake Infrastructure via Terraform Provider
resource "snowflake_table" "target_table" {
  database = "ANALYTICS_DEV"
  schema   = "STAGING"
  name     = "STG_ORDERS"

  column {
    name = "ORDER_ID"
    type = "VARCHAR(50)"
  }
  column {
    name = "CUSTOMER_ID"
    type = "VARCHAR(50)"
  }
  column {
    name = "AMOUNT"
    type = "NUMBER(38,2)"
  }
  column {
    name = "STATUS"
    type = "VARCHAR(20)"
  }
  column {
    name = "PROCESSED_AT"
    type = "TIMESTAMP_NTZ"
  }
}
```
















