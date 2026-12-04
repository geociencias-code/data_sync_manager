#!/bin/bash
# Script para configurar servicio de arranque al encender el equipo SIN iniciar sesión
# - macOS: LaunchDaemon global (/Library/LaunchDaemons/com.syncdata.sftp_s3.plist)
# - Linux: Systemd global (/etc/systemd/system/syncdata-sftp-s3.service)
set -e

DIR="$( cd "$( dirname "${BASH_SOURCE[0]}" )/.." && pwd )"
if [ -f "$DIR/venv/bin/python" ]; then
    PYTHON_EXEC="$DIR/venv/bin/python"
elif [ -f "$DIR/venv/Scripts/python.exe" ]; then
    PYTHON_EXEC="$DIR/venv/Scripts/python.exe"
else
    PYTHON_EXEC="$(which python3 || which python)"
fi
OS="$(uname -s)"
RUN_USER="${SUDO_USER:-$USER}"

echo "=============================================================================="
echo "  Configurador de Inicio Automático al Encender (Sin Iniciar Sesión)"
echo "=============================================================================="
echo "Sistema detectado          : $OS"
echo "Usuario de ejecución       : $RUN_USER"
echo "Directorio de la aplicación: $DIR"
echo "Intérprete Python          : $PYTHON_EXEC"
echo ""

if [ "$OS" = "Darwin" ]; then
    # macOS LaunchDaemon (arranca al encender el equipo, antes del inicio de sesión)
    PLIST_FILE="/Library/LaunchDaemons/com.syncdata.sftp_s3.plist"
    USER_HOME="$(eval echo "~$RUN_USER")"
    OLD_AGENT="$USER_HOME/Library/LaunchAgents/com.syncdata.sftp_s3.plist"

    mkdir -p "$DIR/data"

    # Eliminar LaunchAgent anterior si existe para evitar instancias duplicadas
    if [ -f "$OLD_AGENT" ]; then
        echo "Eliminando LaunchAgent anterior ($OLD_AGENT) para evitar duplicados..."
        launchctl unload "$OLD_AGENT" 2>/dev/null || true
        rm -f "$OLD_AGENT"
    fi

    echo "Generando LaunchDaemon de sistema en $PLIST_FILE (requiere sudo)..."
    cat <<EOF | sudo tee "$PLIST_FILE" > /dev/null
<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
    <key>Label</key>
    <string>com.syncdata.sftp_s3</string>
    <key>UserName</key>
    <string>$RUN_USER</string>
    <key>ProgramArguments</key>
    <array>
        <string>$PYTHON_EXEC</string>
        <string>$DIR/main.py</string>
    </array>
    <key>WorkingDirectory</key>
    <string>$DIR</string>
    <key>EnvironmentVariables</key>
    <dict>
        <key>PATH</key>
        <string>$DIR/bin:/opt/homebrew/bin:/usr/local/bin:/usr/bin:/bin:/usr/sbin:/sbin</string>
    </dict>
    <key>RunAtLoad</key>
    <true/>
    <key>KeepAlive</key>
    <true/>
    <key>ThrottleInterval</key>
    <integer>10</integer>
    <key>StandardOutPath</key>
    <string>$DIR/data/service.log</string>
    <key>StandardErrorPath</key>
    <string>$DIR/data/service_error.log</string>
</dict>
</plist>
EOF

    sudo chown root:wheel "$PLIST_FILE"
    sudo chmod 644 "$PLIST_FILE"

    echo "Cargando LaunchDaemon en el dominio del sistema..."
    sudo launchctl bootout system/com.syncdata.sftp_s3 2>/dev/null || sudo launchctl unload "$PLIST_FILE" 2>/dev/null || true
    sudo launchctl bootstrap system "$PLIST_FILE" 2>/dev/null || sudo launchctl load -w "$PLIST_FILE"

    echo ""
    echo "¡LaunchDaemon registrado y activado en macOS!"
    echo "Ubicación: $PLIST_FILE"
    echo "El programa arrancará automáticamente al encender el Mac, SIN necesidad de iniciar sesión."

    case "$DIR" in
        */Desktop/*|*/Documents/*|*/Downloads/*)
            echo ""
            echo "[AVISO macOS] Tu carpeta está dentro de Desktop/Documents/Downloads."
            echo "Si macOS bloquea el acceso antes del login (TCC), mueve el proyecto a"
            echo "/Users/Shared/data_sync_manager o /opt/data_sync_manager y vuelve a ejecutar este script."
            ;;
    esac

    echo ""
    echo "Comandos útiles:"
    echo "  Detener / Desinstalar: sudo launchctl bootout system/com.syncdata.sftp_s3 && sudo rm -f $PLIST_FILE"

elif [ "$OS" = "Linux" ]; then
    # Linux Systemd Service global (arranca al encender el equipo, antes del inicio de sesión)
    SERVICE_FILE="/etc/systemd/system/syncdata-sftp-s3.service"
    USER_HOME="$(eval echo "~$RUN_USER")"
    OLD_USER_SERVICE="$USER_HOME/.config/systemd/user/syncdata-sftp-s3.service"

    mkdir -p "$DIR/data"

    if [ -f "$OLD_USER_SERVICE" ]; then
        echo "Deshabilitando servicio systemd de usuario anterior para evitar duplicados..."
        systemctl --user disable --now syncdata-sftp-s3.service 2>/dev/null || true
        rm -f "$OLD_USER_SERVICE"
    fi

    echo "Generando archivo de unidad systemd global en $SERVICE_FILE (requiere sudo)..."
    cat <<EOF | sudo tee "$SERVICE_FILE" > /dev/null
[Unit]
Description=DataSync Manager SFTP to S3/FTP Service
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
User=$RUN_USER
WorkingDirectory=$DIR
Environment="PATH=$DIR/bin:/usr/local/bin:/usr/bin:/bin"
ExecStart=$PYTHON_EXEC $DIR/main.py
Restart=always
RestartSec=10
StandardOutput=append:$DIR/data/service.log
StandardError=append:$DIR/data/service_error.log

[Install]
WantedBy=multi-user.target
EOF

    echo "Habilitando y arrancando servicio con systemctl..."
    sudo systemctl daemon-reload
    sudo systemctl enable syncdata-sftp-s3.service
    sudo systemctl restart syncdata-sftp-s3.service

    echo ""
    echo "¡Servicio systemd global habilitado y arrancado en Linux!"
    echo "Ubicación: $SERVICE_FILE"
    echo "El programa arrancará automáticamente al encender el equipo, SIN necesidad de iniciar sesión."
    echo ""
    echo "Comandos útiles:"
    echo "  Estado      : sudo systemctl status syncdata-sftp-s3.service"
    echo "  Detener     : sudo systemctl stop syncdata-sftp-s3.service"
    echo "  Desinstalar : sudo systemctl disable --now syncdata-sftp-s3.service && sudo rm -f $SERVICE_FILE"
else
    echo "Sistema operativo no reconocido directamente. En Windows usa scripts/install_service_windows.bat como Administrador."
    exit 1
fi
