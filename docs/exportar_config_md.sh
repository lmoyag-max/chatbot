#!/usr/bin/env bash
set -euo pipefail

# Ajusta estas rutas si tu proyecto está en otro lugar
PROJ_DIR="/opt/huap-chat"
OUT_MD="$PROJ_DIR/docs/CONFIG_Y_CODIGO_HUAP_CHAT.md"

# Archivos típicos (ajusta si los tuyos se llaman distinto)
FRONT_INDEX="$PROJ_DIR/static/index.html"
FRONT_CSS="$PROJ_DIR/static/styles.css"
FRONT_JS="$PROJ_DIR/static/app.js"

BACKEND_APP="$PROJ_DIR/app.py"
BACKEND_MAIN="$PROJ_DIR/main.py"
REQS="$PROJ_DIR/requirements.txt"
ENV_EX="$PROJ_DIR/.env.example"

SYSTEMD_SERVICE="/etc/systemd/system/huap-chat.service"
APACHE_SITE_000="/etc/apache2/sites-available/000-default.conf"
APACHE_SITE_HUAP="/etc/apache2/sites-available/huap-chat.conf"

timestamp="$(date -Is)"

append_file () {
  local f="$1"
  local lang="$2"
  local title="$3"

  echo "" >> "$OUT_MD"
  echo "## $title" >> "$OUT_MD"
  echo "" >> "$OUT_MD"

  if [[ -f "$f" ]]; then
    echo "**Ruta:** \`$f\`" >> "$OUT_MD"
    echo "" >> "$OUT_MD"
    echo "\`\`\`$lang" >> "$OUT_MD"
    cat "$f" >> "$OUT_MD"
    echo "" >> "$OUT_MD"
    echo "\`\`\`" >> "$OUT_MD"
  else
    echo "> ⚠️ No encontrado: \`$f\` (ajusta la ruta en el script)" >> "$OUT_MD"
  fi
}

sudo bash -c "cat > '$OUT_MD' <<EOF
# Soporte HUAP - Chat IA (Configuración + Código)
**Generado:** $timestamp  
**Servidor:** \$(hostname)  
**Proyecto:** $PROJ_DIR

---

## 1) Descripción rápida
- Front estático (HTML/CSS/JS)
- Backend FastAPI con RAG
- Reverse proxy con Apache
- Servicio systemd para ejecución permanente

## 2) Comandos útiles
### Ver estado servicio
\`\`\`bash
sudo systemctl status huap-chat --no-pager
\`\`\`

### Logs en vivo
\`\`\`bash
sudo journalctl -u huap-chat -f
\`\`\`

### Reiniciar
\`\`\`bash
sudo systemctl restart huap-chat
\`\`\`

### Probar API local
\`\`\`bash
curl -s http://127.0.0.1:8000/health || true
curl -s http://127.0.0.1:8000/docs   || true
\`\`\`

---

# 3) Frontend
EOF"

append_file "$FRONT_INDEX" "html" "3.1 Front - index.html"
append_file "$FRONT_CSS"   "css"  "3.2 Front - styles.css"
append_file "$FRONT_JS"    "javascript" "3.3 Front - app.js"

sudo bash -c "cat >> '$OUT_MD' <<EOF

---

# 4) Backend
EOF"

# Incluye el que exista (app.py o main.py o ambos)
append_file "$BACKEND_APP"  "python" "4.1 Backend - app.py"
append_file "$BACKEND_MAIN" "python" "4.2 Backend - main.py"
append_file "$REQS"         "text"   "4.3 requirements.txt"
append_file "$ENV_EX"       "bash"   "4.4 .env.example (si existe)"

sudo bash -c "cat >> '$OUT_MD' <<EOF

---

# 5) Systemd
EOF"

append_file "$SYSTEMD_SERVICE" "ini" "5.1 Servicio systemd - huap-chat.service"

sudo bash -c "cat >> '$OUT_MD' <<EOF

---

# 6) Apache (Reverse Proxy)
EOF"

append_file "$APACHE_SITE_HUAP" "apacheconf" "6.1 Apache site - huap-chat.conf (si existe)"
append_file "$APACHE_SITE_000"  "apacheconf" "6.2 Apache site - 000-default.conf"

sudo bash -c "cat >> '$OUT_MD' <<EOF

---

# 7) Checklist de producción rápida
- [ ] Puerto backend protegido (solo localhost)
- [ ] Apache con ProxyPass a 127.0.0.1
- [ ] Logs revisados con journalctl
- [ ] Validación de permisos de /opt/huap-chat
- [ ] Variables sensibles solo en .env (no hardcode)

EOF"

echo "OK: Generado -> $OUT_MD"
