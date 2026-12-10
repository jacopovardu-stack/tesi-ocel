@echo off
setlocal
cd /d "%~dp0"
if not exist ".venv\Scripts\python.exe" (
    echo Python non disponibile nell'ambiente .venv del progetto.
    pause
    exit /b 1
)
".venv\Scripts\python.exe" -X utf8 "%~dp0demo_replay_sql.py" %*
set "esito_demo=%ERRORLEVEL%"
if not "%esito_demo%"=="0" pause
exit /b %esito_demo%
