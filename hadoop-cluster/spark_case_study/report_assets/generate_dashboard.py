import os
import csv
import json

base_dir = '/tmp/project/spark_case_study/report_assets/metrics'
csv_files = ['sql_metrics.csv', 'dataframe_metrics.csv', 'rdd_metrics.csv']

data = {
    'SQL': [],
    'DataFrame': [],
    'RDD': []
}
labels = []
first_file = True

for f in csv_files:
    api_name = f.split('_')[0].upper()
    if api_name == 'DATAFRAME':
        api_name = 'DataFrame'
        
    path = os.path.join(base_dir, f)
    if not os.path.exists(path):
        continue
        
    with open(path, 'r', encoding='utf-8') as file:
        reader = csv.DictReader(file)
        for row in reader:
            if first_file:
                labels.append(row['query_id'] + ": " + row['query_title'])
            data[api_name].append(float(row['duration_ms']))
    first_file = False

html_content = f"""
<!DOCTYPE html>
<html lang="en">
<head>
    <meta charset="UTF-8">
    <meta name="viewport" content="width=device-width, initial-scale=1.0">
    <title>Spark Analytics Benchmark</title>
    <script src="https://cdn.jsdelivr.net/npm/chart.js"></script>
    <style>
        body {{ 
            font-family: 'Segoe UI', Tahoma, Geneva, Verdana, sans-serif; 
            background-color: #f0f2f5; 
            margin: 0; 
            padding: 40px 20px; 
            color: #333;
        }}
        .container {{ 
            max-width: 1200px; 
            margin: auto; 
            background: white; 
            padding: 30px; 
            border-radius: 12px; 
            box-shadow: 0 8px 16px rgba(0,0,0,0.1); 
        }}
        h1 {{ 
            text-align: center; 
            color: #1a202c; 
            margin-bottom: 5px;
            font-size: 2.2rem;
        }}
        p.subtitle {{
            text-align: center;
            color: #718096;
            margin-bottom: 40px;
            font-size: 1.1rem;
        }}
        canvas {{ 
            margin-top: 20px; 
        }}
        .insights {{
            margin-top: 40px;
            padding: 20px;
            background-color: #ebf8ff;
            border-left: 5px solid #3182ce;
            border-radius: 4px;
        }}
        .insights h3 {{
            margin-top: 0;
            color: #2b6cb0;
        }}
    </style>
</head>
<body>
    <div class="container">
        <h1>🚀 Spark API Performance Benchmark</h1>
        <p class="subtitle">Execution Time Comparison: SQL vs DataFrame vs RDD</p>
        
        <canvas id="benchmarkChart" height="120"></canvas>
        
        <div class="insights">
            <h3>📊 Key Observations for your Report</h3>
            <ul>
                <li><strong>Catalyst Impact (Q1, Q2):</strong> Notice the massive gap between RDD and SQL/DataFrame. Tungsten code generation drastically speeds up filtering operations.</li>
                <li><strong>Structured APIs equivalence:</strong> SQL and DataFrame times are very similar since they both compile to the exact same Physical Plan.</li>
                <li><strong>Caching Edge (Q10):</strong> Caching in-memory columnar data with DataFrames is superior to caching python objects in RDDs.</li>
            </ul>
        </div>
    </div>
    <script>
        const ctx = document.getElementById('benchmarkChart').getContext('2d');
        const data = {{
            labels: {json.dumps(labels)},
            datasets: [
                {{
                    label: 'SQL API (ms)',
                    data: {json.dumps(data.get('SQL', []))},
                    backgroundColor: 'rgba(54, 162, 235, 0.85)',
                    borderColor: 'rgba(54, 162, 235, 1)',
                    borderWidth: 1,
                    borderRadius: 4
                }},
                {{
                    label: 'DataFrame API (ms)',
                    data: {json.dumps(data.get('DataFrame', []))},
                    backgroundColor: 'rgba(255, 159, 64, 0.85)',
                    borderColor: 'rgba(255, 159, 64, 1)',
                    borderWidth: 1,
                    borderRadius: 4
                }},
                {{
                    label: 'RDD API (ms)',
                    data: {json.dumps(data.get('RDD', []))},
                    backgroundColor: 'rgba(255, 99, 132, 0.85)',
                    borderColor: 'rgba(255, 99, 132, 1)',
                    borderWidth: 1,
                    borderRadius: 4
                }}
            ]
        }};
        
        const config = {{
            type: 'bar',
            data: data,
            options: {{
                responsive: true,
                plugins: {{
                    legend: {{ 
                        position: 'top', 
                        labels: {{ font: {{ size: 14, family: "'Segoe UI', sans-serif" }} }}
                    }},
                    tooltip: {{
                        mode: 'index',
                        intersect: false,
                        callbacks: {{
                            label: function(context) {{
                                return context.dataset.label + ': ' + context.parsed.y + ' ms';
                            }}
                        }}
                    }}
                }},
                scales: {{
                    y: {{
                        beginAtZero: true,
                        title: {{ 
                            display: true, 
                            text: 'Execution Time (Milliseconds) - Lower is Better',
                            font: {{ size: 14, weight: 'bold' }}
                        }}
                    }},
                    x: {{
                        ticks: {{
                            callback: function(value, index, values) {{
                                // Truncate long labels for better viewing
                                let label = this.getLabelForValue(value);
                                return label.length > 20 ? label.substr(0, 17) + '...' : label;
                            }}
                        }}
                    }}
                }}
            }}
        }};
        
        new Chart(ctx, config);
    </script>
</body>
</html>
"""

output_path = '/tmp/project/spark_case_study/report_assets/benchmark_dashboard.html'
with open(output_path, 'w', encoding='utf-8') as f:
    f.write(html_content)

print(f"✅ Interactive Dashboard generated successfully at: {output_path}")
print("You can now open this HTML file directly in your web browser!")
