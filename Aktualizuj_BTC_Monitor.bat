@echo off
git -C "C:\Users\mlewa\OneDrive\Pulpit\btc-audience-monitor" pull --ff-only
exit /b %errorlevel%