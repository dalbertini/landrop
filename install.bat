@echo off
rem LanDrop - installation des dependances et lancement
cd /d "%~dp0"
echo ============================================
echo   Installation de LanDrop (dependances)...
echo ============================================
py -m pip install -r requirements.txt
if errorlevel 1 (
    echo.
    echo Echec de l'installation. Verifie que Python est installe :
    echo https://www.python.org/downloads/  ^(coche "Add python.exe to PATH"^)
    pause
    exit /b 1
)
echo.
echo ============================================
echo   Installation terminee ! Lancement de LanDrop...
echo ============================================
start "" pythonw app.py
exit /b 0
