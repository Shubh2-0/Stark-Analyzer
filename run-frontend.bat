@echo off
SETLOCAL
echo ================================================
echo   STARK ANALYZER - Frontend Launcher (SAFE)
echo ================================================
echo [INFO] RAM Limit: 1.5GB
echo [INFO] Engine: Forcing Webpack (Stable)
echo [INFO] Path: C:\Users\ASUS\Downloads\Stark-Analyzer-project\frontend
echo.

cd /d "C:\Users\ASUS\Downloads\Stark-Analyzer-project\frontend"

:: Establecer limite de memoria para Node.js
set NODE_OPTIONS=--max-old-space-size=1536

if not exist "node_modules" (
    echo [ERROR] No se encontro la carpeta node_modules.
    pause
    exit /b 1
)

echo [INFO] Iniciando servidor Next.js con Webpack...
echo.

:: Forzamos el uso de Webpack mediante el flag --webpack para evitar conflictos con Turbopack
call node_modules\.bin\next.cmd dev --webpack

ENDLOCAL
