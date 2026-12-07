@echo off
setlocal
cd /d "%~dp0"
if not exist .venv\Scripts\python.exe (
    where py >nul 2>nul
    if errorlevel 1 (
        python -m venv .venv
    ) else (
        py -3 -m venv .venv
    )
    if errorlevel 1 goto fail
)
.venv\Scripts\python.exe -c "import sys; assert sys.version_info >= (3,10); import pymysql, openpyxl, xlrd, dotenv, cryptography" >nul 2>nul
if errorlevel 1 (
    echo Installing required Python packages...
    .venv\Scripts\python.exe -m pip install --disable-pip-version-check -r requirements.txt
    if errorlevel 1 goto fail
)
.venv\Scripts\python.exe bootstrap.py
if errorlevel 1 goto fail
.venv\Scripts\python.exe importer.py %*
exit /b %errorlevel%
:fail
echo Startup failed. Check Python 3.10+, network access to pip and the error above.
exit /b 1
