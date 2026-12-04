@echo off
setlocal EnableDelayedExpansion
REM ==============================================================================
REM Script para configurar inicio automatico al encender Windows (SIN iniciar sesion)
REM Registra una Tarea Programada de Sistema (Al iniciar como SYSTEM)
REM Requiere ejecutarse como Administrador (Clic derecho -> Ejecutar como administrador)
REM ==============================================================================
title DataSync Manager - Servicio de Inicio Automatico (Windows)
color 0B

echo ==============================================================================
echo   Configurador de Inicio Automatico al Encender (Sin Iniciar Sesion)
echo ==============================================================================
echo.

REM 1. Verificar permisos de Administrador
net session >nul 2>&1
if %errorlevel% neq 0 (
    echo [ERROR] Este script requiere permisos de Administrador para registrar
    echo         el arranque al encender el equipo sin iniciar sesion.
    echo.
    echo Por favor: haz clic derecho en este archivo y selecciona
    echo            "Ejecutar como administrador".
    echo.
    pause
    exit /b 1
)

REM 2. Resolver rutas de la aplicacion y Python
cd /d "%~dp0\.."
set "APP_DIR=%CD%"
set "TASK_NAME=DataSyncManager_Boot"
set "PYTHON_EXEC="

if exist "%APP_DIR%\venv\Scripts\pythonw.exe" (
    set "PYTHON_EXEC=%APP_DIR%\venv\Scripts\pythonw.exe"
) else if exist "%APP_DIR%\venv\Scripts\python.exe" (
    set "PYTHON_EXEC=%APP_DIR%\venv\Scripts\python.exe"
) else (
    for /f "delims=" %%I in ('where pythonw 2^>nul') do (
        if not defined PYTHON_EXEC set "PYTHON_EXEC=%%I"
    )
    if not defined PYTHON_EXEC (
        for /f "delims=" %%I in ('where python 2^>nul') do (
            if not defined PYTHON_EXEC set "PYTHON_EXEC=%%I"
        )
    )
)

if not defined PYTHON_EXEC (
    echo [ERROR] No se encontro Python ni el entorno virtual ^(venv^).
    echo         Ejecuta primero install.bat para configurar el entorno.
    echo.
    pause
    exit /b 1
)

if not exist "%APP_DIR%\data" mkdir "%APP_DIR%\data"

echo Directorio de la aplicacion : %APP_DIR%
echo Interprete Python           : %PYTHON_EXEC%
echo Nombre de la tarea          : %TASK_NAME%
echo Cuenta de ejecucion         : SYSTEM ^(al encender la PC^)
echo.

REM 3. Eliminar antiguo script VBS de la carpeta Startup para evitar duplicados
set "OLD_VBS=%APPDATA%\Microsoft\Windows\Start Menu\Programs\Startup\DataSyncPro_AutoStart.vbs"
if exist "%OLD_VBS%" (
    echo Eliminando antiguo inicio por sesion ^(%OLD_VBS%^)...
    del /f /q "%OLD_VBS%" >nul 2>&1
)

REM 4. Registrar la tarea en el Programador de Tareas usando PowerShell nativo
echo Registrando tarea de sistema en Windows...
powershell -NoProfile -ExecutionPolicy Bypass -Command ^
    "$ErrorActionPreference = 'Stop'; " ^
    "$q = [char]34; " ^
    "$action = New-ScheduledTaskAction -Execute $env:PYTHON_EXEC -Argument ($q + $env:APP_DIR + '\main.py' + $q) -WorkingDirectory $env:APP_DIR; " ^
    "$trigger = New-ScheduledTaskTrigger -AtStartup; " ^
    "$trigger.Delay = 'PT15S'; " ^
    "$principal = New-ScheduledTaskPrincipal -UserId 'SYSTEM' -LogonType ServiceAccount -RunLevel Highest; " ^
    "$settings = New-ScheduledTaskSettingsSet -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries -StartWhenAvailable -ExecutionTimeLimit (New-TimeSpan -Seconds 0) -RestartCount 999 -RestartInterval (New-TimeSpan -Minutes 1) -MultipleInstances IgnoreNew -Hidden; " ^
    "Register-ScheduledTask -TaskName $env:TASK_NAME -Action $action -Trigger $trigger -Principal $principal -Settings $settings -Description 'DataSync Manager - Auto-start on system boot without user login' -Force | Out-Null"

if %errorlevel% equ 0 (
    echo.
    echo ==============================================================================
    echo   [OK] Servicio de arranque registrado con exito.
    echo.
    echo   - El programa iniciara automaticamente al encender o reiniciar la PC,
    echo     SIN necesidad de iniciar sesion en Windows.
    echo   - Se ejecuta en segundo plano como SYSTEM sin ventana visible.
    echo   - Si falla, se reinicia automaticamente tras 1 minuto.
    echo.
    echo   Comandos utiles ^(como Administrador^):
    echo     Iniciar ahora : schtasks /Run /TN "%TASK_NAME%"
    echo     Detener       : schtasks /End /TN "%TASK_NAME%"
    echo     Desinstalar   : schtasks /Delete /TN "%TASK_NAME%" /F
    echo ==============================================================================
) else (
    echo.
    echo [ERROR] No se pudo registrar la tarea en el Programador de Tareas.
)

echo.
pause
endlocal
