@echo off
setlocal
cd /d "%~dp0.."
if not exist ".venv\Scripts\python.exe" (
    echo Python non disponibile nell'ambiente .venv del progetto.
    pause
    exit /b 1
)
".venv\Scripts\python.exe" -X utf8 -m collaudi.demo_replay_flusso %*
set "esito_demo=%ERRORLEVEL%"
if not "%esito_demo%"=="0" pause
exit /b %esito_demo%
