@echo off
chcp 65001 >nul
cd /d "%~dp0"
title Frangor-Server
node frangor-start.js
echo.
echo Server beendet.
pause
