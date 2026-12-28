@echo off
chcp 65001 >nul
cd /d "%~dp0"
title Frangor-Server (bis 22:00)
node frangor-start.js --until 22:00
