import subprocess
import sys
from pathlib import Path

PIPELINE_DIR = Path(__file__).parent

SCRIPTS = [
    "1_init_database.py",
    "2_load_incremental_rates.py",
    "3_report.py",
    "4_dbt_build.py",
]

def run_script(script_name):
    print(f"\n=== Running {script_name} ===")
    script_path = PIPELINE_DIR / script_name
    result = subprocess.run([sys.executable, str(script_path)])
    return result.returncode == 0 

def main():
    for script_name in SCRIPTS:
        if not run_script(script_name):
            print(f"\nPIPELINE FAILED at {script_name}. Next steps skipped.")
            sys.exit(1)
    print("\nPIPELINE SUCCESS: all steps completed.") 


if __name__ == "__main__":
   main()           