@echo off
powershell -NoProfile -ExecutionPolicy Bypass -File "%~dp0vigie.ps1" %*
exit /b %ERRORLEVEL%
