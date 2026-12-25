import os
import subprocess
import sys
from pathlib import Path

from dotenv import load_dotenv

PIPELINE_DIR = Path(__file__).parent
DBT_DIR = PIPELINE_DIR / "fx_dbt"

load_dotenv(PIPELINE_DIR / ".env")

def run_dbt_build():
    dbt_exe = Path(sys.executable).parent / "dbt.exe"
    result = subprocess.run([str(dbt_exe), "build"], cwd=DBT_DIR, env=os.environ)
    return result.returncode == 0 


if __name__ == "__main__":
    if run_dbt_build():
        print("dbt build SUCCESS: models built and all tests passed.")
    else:
        print("dbt build FAILED: check the dbt output above.")
        sys.exit(1)    