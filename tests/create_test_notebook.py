from pathlib import Path
import nbformat as nbf

root = Path(__file__).resolve().parents[1]

nb = nbf.v4.new_notebook()

nb["cells"] = [
    nbf.v4.new_markdown_cell(
        "# Global News and Event Intelligence System\n"
        "## Notebook 00: Environment Verification\n\n"
        "Purpose: verify Python, Java, Spark and project dependencies."
    ),

    nbf.v4.new_code_cell(
        "import sys\n"
        "import os\n"
        "import pandas as pd\n"
        "import numpy as np\n"
        "import pyspark\n\n"
        "print('Python:', sys.version.split()[0])\n"
        "print('PySpark:', pyspark.__version__)\n"
        "print('Pandas:', pd.__version__)\n"
        "print('NumPy:', np.__version__)\n"
        "print('JAVA_HOME:', os.environ.get('JAVA_HOME'))"
    ),

    nbf.v4.new_code_cell(
        "from pyspark.sql import SparkSession\n"
        "from pyspark.sql import functions as F\n\n"
        "spark = (\n"
        "    SparkSession.builder\n"
        "    .appName('GlobalNewsIntelligence')\n"
        "    .master('local[2]')\n"
        "    .config('spark.driver.memory', '1g')\n"
        "    .config('spark.sql.shuffle.partitions', '4')\n"
        "    .config('spark.driver.host', '127.0.0.1')\n"
        "    .config('spark.driver.bindAddress', '127.0.0.1')\n"
        "    .config('spark.ui.enabled', 'false')\n"
        "    .getOrCreate()\n"
        ")\n\n"
        "spark.sparkContext.setLogLevel('ERROR')\n"
        "print('Spark version:', spark.version)\n"
        "print('Spark master:', spark.sparkContext.master)"
    ),

    nbf.v4.new_code_cell(
        "df = spark.range(100000).withColumn(\n"
        "    'value', F.col('id') * 2\n"
        ")\n\n"
        "df.show(5)\n"
        "assert df.count() == 100000\n\n"
        "df.select(\n"
        "    F.count('value').alias('count'),\n"
        "    F.mean('value').alias('mean'),\n"
        "    F.min('value').alias('minimum'),\n"
        "    F.max('value').alias('maximum'),\n"
        "    F.stddev('value').alias('standard_deviation')\n"
        ").show()\n\n"
        "print('SUCCESS: Spark computation verified.')"
    ),

    nbf.v4.new_code_cell(
        "spark.stop()\n"
        "print('SUCCESS: Notebook environment verified.')"
    ),
]

nb["metadata"]["kernelspec"] = {
    "display_name": "Python 3.12 - Global News Intelligence",
    "language": "python",
    "name": "global_news_intelligence",
}

output = root / "notebooks" / "00_environment_verification.ipynb"

nbf.write(nb, output)

print("[OK] Notebook created:", output)
