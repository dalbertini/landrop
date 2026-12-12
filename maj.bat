@echo off
rem LanDrop - mise a jour depuis GitHub (git pull) + dependances
cd /d "%~dp0"
echo ============================================
echo   Mise a jour de LanDrop...
echo ============================================
where git >nul 2>nul
if errorlevel 1 (
    echo.
    echo git n'est pas installe : https://git-scm.com/download/win
    pause
    exit /b 1
)
git pull
if errorlevel 1 (
    echo.
    echo Echec du git pull. Verifie ta connexion internet.
    echo ^(Si ce dossier n'est pas un clone git, fais une fois :^)
    echo   git clone https://github.com/dalbertini/landrop.git
    pause
    exit /b 1
)
py -m pip install -r requirements.txt
echo.
echo ============================================
echo   Mise a jour terminee ! Relance LanDrop ^(pythonw app.py^).
echo ============================================
pause
