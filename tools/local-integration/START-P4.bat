@echo off
setlocal
cd /d "%~dp0..\.."
if "%~1"=="a" (
  .\relational\.venv\Scripts\python.exe -X utf8 outputs\integration\run_p4_service.py a
  exit /b %errorlevel%
)
if "%~1"=="web" (
  .\etl_project\.venv\Scripts\python.exe -X utf8 outputs\integration\run_p4_service.py web
  exit /b %errorlevel%
)
if "%~1"=="bc" (
  docker start amazon-movie-a-db
  docker compose --env-file outputs\integration\local-bc\.env -f outputs\integration\p4-release-20261227\compose.json up -d
  exit /b %errorlevel%
)
echo Usage: START-P4.bat bc ^| a ^| web
echo Start Docker Desktop first, then use separate terminals for a and web.
echo Do not start duplicate services when these ports are already listening.
endlocal
