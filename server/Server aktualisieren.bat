@echo off
chcp 65001 >nul
cd /d "%~dp0"
title Frangor-Server aktualisieren
node frangor-start.js --aktualisieren
echo.
pause
