# Basic Pipeline Example

This example demonstrates how to create and run a simple data processing pipeline using Pipeline Forge.

## Pipeline Configuration (pipeline.yaml)

```yaml
name: basic_data_pipeline
version: "1.0"
description: "A simple ETL pipeline for processing customer data"

tasks:
  - name: download_data
    command: "curl -o raw_data.csv https://example.com/data.csv"
    timeout: 120
    environment:
      HTTP_TIMEOUT: "30"
    
  - name: validate_data
    command: "python scripts/validate.py raw_data.csv"
    dependencies: ["download_data"]
    timeout: 60
    retry:
      max_attempts: 2
      backoff_factor: 1.0
    
  - name: clean_data
    command: "python scripts/clean.py raw_data.csv clean_data.csv"
    dependencies: ["validate_data"]
    timeout: 300
    
  - name: transform_data
    command: "python scripts/transform.py clean_data.csv transformed_data.csv"
    dependencies: ["clean_data"]
    timeout: 600
    retry:
      max_attempts: 3
      backoff_factor: 1.5
    
  - name: load_database
    command: "python scripts/load.py transformed_data.csv"
    dependencies: ["transform_data"]
    timeout: 180
    environment:
      DB_CONNECTION: "postgresql://user:pass@localhost/db"
    
  - name: generate_report
    command: "python scripts/report.py"
    dependencies: ["load_database"]
    timeout: 120

settings:
  parallel_tasks: 2
  log_level: INFO
  dashboard_enabled: true
  output_dir: "./pipeline_outputs"
```

## Python Scripts

### validate.py

```python
import sys
import pandas as pd

def validate_csv(filepath):
    try:
        df = pd.read_csv(filepath)
        
        # Check if file is empty
        if df.empty:
            raise ValueError("CSV file is empty")
        
        # Check required columns
        required_columns = ['customer_id', 'name', 'email', 'purchase_date']
        missing_columns = set(required_columns) - set(df.columns)
        
        if missing_columns:
            raise ValueError(f"Missing required columns: {missing_columns}")
        
        # Check for null values in critical columns
        if df['customer_id'].isnull().any():
            raise ValueError("Null values found in customer_id column")
        
        print(f"Validation successful: {len(df)} rows processed")
        return True
        
    except Exception as e:
        print(f"Validation failed: {str(e)}")
        sys.exit(1)

if __name__ == "__main__":
    if len(sys.argv) != 2:
        print("Usage: python validate.py <csv_file>")
        sys.exit(1)
    
    validate_csv(sys.argv[1])
```

### clean.py

```python
import sys
import pandas as pd
import re

def clean_data(input_file, output_file):
    try:
        df = pd.read_csv(input_file)
        
        # Remove duplicates based on customer_id
        df = df.drop_duplicates(subset=['customer_id'])
        
        # Clean email addresses
        df['email'] = df['email'].str.lower().str.strip()
        
        # Validate email format
        email_pattern = r'^[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}$'
        df = df[df['email'].str.match(email_pattern, na=False)]
        
        # Clean names
        df['name'] = df['name'].str.title().str.strip()
        
        # Convert purchase_date to datetime
        df['purchase_date'] = pd.to_datetime(df['purchase_date'])
        
        # Save cleaned data
        df.to_csv(output_file, index=False)
        
        print(f"Data cleaned successfully: {len(df)} rows saved to {output_file}")
        
    except Exception as e:
        print(f"Data cleaning failed: {str(e)}")
        sys.exit(1)

if __name__ == "__main__":
    if len(sys.argv) != 3:
        print("Usage: python clean.py <input_file> <output_file>")
        sys.exit(1)
    
    clean_data(sys.argv[1], sys.argv[2])
```

## Running the Pipeline

### Command Line

```bash
# Run the pipeline
pipeline-forge run pipeline.yaml

# Run with dashboard
pipeline-forge run pipeline.yaml --dashboard

# Validate configuration only
pipeline-forge validate pipeline.yaml

# Run specific tasks
pipeline-forge run pipeline.yaml --tasks download_data,validate_data
```

### Python API

```python
from pipeline_forge import Pipeline
from pipeline_forge.dashboard import TerminalDashboard

# Create and run pipeline
pipeline = Pipeline("basic_data_pipeline", "pipeline.yaml")

# Optional: Start dashboard
dashboard = TerminalDashboard()
dashboard.start(pipeline)

# Execute pipeline
try:
    result = pipeline.run()
    print(f"Pipeline completed successfully in {result.duration} seconds")
    print(f"Tasks executed: {result.completed_tasks}")
except Exception as e:
    print(f"Pipeline failed: {str(e)}")
```

## Expected Output

```
┌─ Pipeline: basic_data_pipeline ─────────────────────────┐
│ Status: Running                                         │
│ Progress: 3/6 tasks completed                           │
│ Runtime: 00:02:45                                       │
├─────────────────────────────────────────────────────────┤
│ ✓ download_data        [████████████] 100% (0:00:15)   │
│ ✓ validate_data        [████████████] 100% (0:00:03)   │
│ ✓ clean_data           [████████████] 100% (0:00:08)   │
│ → transform_data       [████████    ] 80%  (0:01:20)   │
│ ⏳ load_database        [            ] 0%   (waiting)   │
│ ⏳ generate_report      [            ] 0%   (waiting)   │
└─────────────────────────────────────────────────────────┘
```

## Error Handling

The pipeline includes built-in retry mechanisms and error handling:

- Tasks with retry configuration will automatically retry on failure
- Failed tasks will display detailed error messages
- Dependencies ensure tasks run in the correct order
- Timeout settings prevent tasks from running indefinitely

## Next Steps

After running this basic example, you can:

1. Add more complex data transformations
2. Integrate with external APIs and databases
3. Set up distributed execution across multiple nodes
4. Create custom plugins for specialized processing
5. Monitor performance with built-in analytics
