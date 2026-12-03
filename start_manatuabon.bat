@echo off
echo ===================================================
echo     MANATUABON STARTUP
echo ===================================================
echo.

cd /d "%~dp0"

set "PYTHON_EXE=%~dp0.venv\Scripts\python.exe"
if not exist "%PYTHON_EXE%" set "PYTHON_EXE=python"

echo [1/5] Starting UI Server (Port 8765)...
start "Manatuabon UI Server" cmd /c ""%PYTHON_EXE%" -m http.server 8765 --bind 127.0.0.1"

echo [2/5] Starting Agent Brain (Port 7777)...
start "Manatuabon Agent" cmd /c ""%PYTHON_EXE%" -m manatuabon --watch "%~dp0renders" --inbox "%~dp0inbox" --port 7777"

echo [3/5] Securing STScI API Worker (MAST JWST Archive)...
start "STScI Worker" cmd /c ""%PYTHON_EXE%" -m manatuabon.workers.mast_worker"

echo [4/5] Securing ALMA/SETI Radio Worker...
start "Radio Worker" cmd /c ""%PYTHON_EXE%" -m manatuabon.workers.radio_worker"

echo [5/5] Starting High-Energy Transient Worker (Swift/MAXI)...
start "Transient Worker" cmd /c ""%PYTHON_EXE%" -m manatuabon.workers.transient_worker"

echo.
echo Close the popup command windows to stop the servers.
echo.
pause
