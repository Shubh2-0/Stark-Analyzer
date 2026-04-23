@echo off
echo ================================================
echo   STARK ANALYZER - Backend Launcher
echo ================================================
echo.

set "BACKEND_DIR=%~dp0backend"
set "JAVA_HOME=C:\Program Files\Java\jdk-21.0.10"
set "JAVA_EXE=%JAVA_HOME%\bin\java.exe"

:: Verificar que existe el pom.xml
if not exist "%BACKEND_DIR%\pom.xml" (
    echo [ERROR] No se encontro backend\pom.xml
    pause
    exit /b 1
)

:: Verificar Java
if not exist "%JAVA_EXE%" (
    echo [ERROR] No se encontro Java en: %JAVA_EXE%
    echo         Ajusta la variable JAVA_HOME en este script.
    pause
    exit /b 1
)

echo [INFO] Java: %JAVA_EXE%
echo [INFO] Backend: %BACKEND_DIR%
echo.
echo [INFO] Por favor, abre el proyecto usando el archivo:
echo.
echo        stark-analyzer.code-workspace
echo.
echo [INFO] Luego en VS Code, presiona F5 o usa el boton
echo        "Run" que aparece en AnalyzerApplication.java
echo.
echo [INFO] Alternativamente, si tienes Maven instalado:
echo        cd backend ^&^& mvn spring-boot:run
echo.
echo ================================================
echo   Para instalar Maven: https://maven.apache.org/download.cgi
echo   Agrega C:\apache-maven-3.x.x\bin al PATH del sistema
echo ================================================
echo.
pause
