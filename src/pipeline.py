from src.extract import run_extract
from src.transform import run_transform
from src.load import run_load
from src.checks import run_checks
from src.kpi_report import run_kpi_report

if __name__ == "__main__":
    run_extract()
    run_transform()
    run_load()
    run_checks()
    run_kpi_report()