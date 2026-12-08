@echo off
cd /d "%~dp0"

if not exist ".venv\Scripts\python.exe" goto setup
goto run

:setup
echo [1/2] Creating virtual environment...
python -m venv .venv
if errorlevel 1 goto fail_python
echo [2/2] Installing dependencies...
.venv\Scripts\python.exe -m pip install -q --upgrade pip
.venv\Scripts\python.exe -m pip install -q -r requirements.txt
if errorlevel 1 goto fail_deps
echo Ready.
echo.

:run
.venv\Scripts\python.exe download_minute.py %*
if errorlevel 1 pause
exit /b 0

:fail_python
echo Failed to create venv. Please install Python 3.9+ and add it to PATH.
pause
exit /b 1

:fail_deps
echo Failed to install dependencies.
pause
exit /b 1
