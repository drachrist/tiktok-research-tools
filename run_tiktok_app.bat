@echo off
echo Starting TikTok Research App...
echo.

REM Change to the folder this .bat file lives in
cd /d "%~dp0"

REM Install or update dependencies silently (also upgrades an older Streamlit)
echo Checking dependencies (the first launch after an update can take a minute)...
py -m pip install -r requirements >nul 2>&1

REM Launch the app
py -m streamlit run tiktok_research_app.py

pause
