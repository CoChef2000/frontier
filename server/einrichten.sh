#!/usr/bin/env bash
# Frangor-Server auf einem Linux-Server einrichten (Ubuntu ab 22.04 oder Debian ab 12), z. B. einem VPS bei Infomaniak.
#
# Auf dem Server als root ausführen, es braucht sonst keine Dateien:
#   curl -fsSLO https://raw.githubusercontent.com/CoChef2000/frontier/main/server/einrichten.sh && sudo bash einrichten.sh
# (nicht „curl … | sudo bash“: Auf Ubuntu 26.04 bleibt es damit bei der ersten Frage stehen)
#
# Fragt nach dem Server-Schlüssel (frs_…) und, wenn vorhanden, nach einer eigenen Domain. Darf jederzeit noch einmal laufen:
# Schlüssel, Einstellungen und Partien bleiben, auch die Fassung.
# Eine neue Fassung holt der Server nur, wenn man es ihm sagt: frangor-update
#   FRANGOR_DOMAIN=spiel.beispiel.ch  FRANGOR_SCHLUESSEL=frs_…   statt der Fragen
set -euo pipefail

QUELLE="${FRANGOR_QUELLE:-https://raw.githubusercontent.com/CoChef2000/frontier/main/server/}"
ORDNER=/opt/frangor
KONFIG=$ORDNER/frontier-server.json
sag() { printf '\n\033[1m%s\033[0m\n' "$*"; }
halt() { printf '\nAbgebrochen: %s\n' "$*" >&2; exit 1; }
frage() { local a=''; if { true < /dev/tty; } 2>/dev/null; then read -r -p "$1" a < /dev/tty || true; fi; printf '%s' "$a"; }

[ "$(id -u)" = 0 ] || halt 'Bitte mit sudo oder als root ausführen.'
command -v apt-get >/dev/null || halt 'Dieses Skript kennt nur Ubuntu und Debian.'
command -v systemctl >/dev/null || halt 'Dieses Skript braucht systemd.'

if [ ! -t 0 ] && [ -z "${FRANGOR_SCHLUESSEL:-}" ] && { true < /dev/tty; } 2>/dev/null; then
  halt "So kann das Skript nichts fragen. Bitte diese Zeile nehmen:
  curl -fsSLO ${QUELLE}einrichten.sh && sudo bash einrichten.sh"
fi

sag '1/6  Programme'
export DEBIAN_FRONTEND=noninteractive
apt-get update -qq
apt-get install -y -qq curl ca-certificates xz-utils unattended-upgrades >/dev/null
NODE=$(command -v node || true)
if [ -z "$NODE" ] || [ "$("$NODE" -p 'process.versions.node.split(".")[0]')" -lt 18 ]; then
  case "$(uname -m)" in x86_64) ART=x64 ;; aarch64) ART=arm64 ;; *) halt "Unbekannter Prozessor: $(uname -m)" ;; esac
  T=$(mktemp -d); trap 'rm -rf "$T"' EXIT
  curl -fsSL https://nodejs.org/dist/latest-v22.x/SHASUMS256.txt -o "$T/summen"
  DATEI=$(grep -o "node-v[0-9.]*-linux-$ART.tar.xz" "$T/summen" | head -n 1)
  curl -fsSL "https://nodejs.org/dist/latest-v22.x/$DATEI" -o "$T/$DATEI"
  (cd "$T" && grep " $DATEI\$" summen | sha256sum -c --quiet -) || halt 'Node.js kam beschädigt an.'
  rm -rf /opt/frangor-node; mkdir -p /opt/frangor-node
  tar -xJf "$T/$DATEI" -C /opt/frangor-node --strip-components=1
  NODE=/opt/frangor-node/bin/node
fi
echo "Node.js $("$NODE" --version)"
if ! command -v caddy >/dev/null; then
  if ! apt-get install -y -qq caddy >/dev/null 2>&1; then
    # ältere Systeme: aus der offiziellen Quelle von Caddy
    apt-get install -y -qq gnupg debian-keyring debian-archive-keyring apt-transport-https >/dev/null
    curl -fsSL https://dl.cloudsmith.io/public/caddy/stable/gpg.key | gpg --dearmor --yes -o /usr/share/keyrings/caddy-stable-archive-keyring.gpg
    curl -fsSL https://dl.cloudsmith.io/public/caddy/stable/debian.deb.txt > /etc/apt/sources.list.d/caddy-stable.list
    apt-get update -qq; apt-get install -y -qq caddy >/dev/null
  fi
fi

sag '2/6  Frangor-Server laden'
id frangor >/dev/null 2>&1 || useradd --system --home-dir "$ORDNER" --shell /usr/sbin/nologin frangor
mkdir -p "$ORDNER"
if [ ! -f "$ORDNER/start.json" ]; then # läuft er schon, bleibt seine Fassung; neue holt „frangor-update“
  curl -fsSL "${QUELLE}server.json" -o "$ORDNER/server.json" || halt "Unter ${QUELLE} liegt noch kein Server."
  for D in frangor-server.js frangor-karten.json frangor-start.js version.json; do
    curl -fsSL "$QUELLE$D" -o "$ORDNER/$D"
    SOLL=$("$NODE" -p "JSON.parse(require('fs').readFileSync('$ORDNER/server.json','utf8')).dateien['$D'].sha256")
    echo "$SOLL  $ORDNER/$D" | sha256sum -c --quiet - || halt "$D kam beschädigt an. Bitte noch einmal versuchen."
  done
fi

sag '3/6  Adresse'
ALT=$([ -f "$KONFIG" ] && "$NODE" -p "(JSON.parse(require('fs').readFileSync('$KONFIG','utf8')).adresse||'').replace(/^wss:\/\//,'')" || true)
DOMAIN="${FRANGOR_DOMAIN:-}"
[ -n "$DOMAIN" ] || DOMAIN=$(frage "Eigene Domain, die auf diesen Server zeigt (leer lassen = ${ALT:-automatische Adresse}): ")
[ -n "$DOMAIN" ] || DOMAIN="$ALT"
if [ -z "$DOMAIN" ]; then
  IP=$(curl -4 -fsS --max-time 10 https://api.ipify.org || hostname -I | awk '{print $1}')
  DOMAIN="$(echo "$IP" | tr . -).sslip.io" # kostenlose Adresse, die genau auf diese IP zeigt; so geht Verschlüsselung ohne eigene Domain
fi
[[ "$DOMAIN" =~ ^[A-Za-z0-9.-]+$ ]] || halt "„$DOMAIN“ ist keine gültige Domain."
echo "Adresse: $DOMAIN"

sag '4/6  Schlüssel'
SCHLUESSEL="${FRANGOR_SCHLUESSEL:-}"
HAT=''; if grep -q '"schluessel"' "$KONFIG" 2>/dev/null; then HAT=1; fi
gueltig() { [[ "$SCHLUESSEL" =~ ^frs_[0-9a-f]+$ ]] || { [ -z "$SCHLUESSEL" ] && [ -n "$HAT" ]; }; }
for _ in 1 2 3 4 5; do
  [ -z "$SCHLUESSEL" ] || break
  SCHLUESSEL=$(frage "Server-Schlüssel aus Supabase, beginnt mit frs_${HAT:+ (leer lassen = der bisherige)}: " | tr -d '[:space:]"')
  if gueltig; then break; fi
  echo 'Das ist kein Server-Schlüssel. Er beginnt mit frs_.' >&2; SCHLUESSEL=''
done
gueltig || halt 'Ohne Server-Schlüssel findet das Spiel den Server nicht. Bitte noch einmal starten und ihn einfügen.'
# über die Umgebung statt als Argument, damit der Schlüssel in keiner Prozessliste steht
K="$KONFIG" S="$SCHLUESSEL" D="$DOMAIN" "$NODE" -e '
  const fs = require("fs"), { K, S, D } = process.env;
  let k = {}; try { k = JSON.parse(fs.readFileSync(K, "utf8")); } catch {}
  if (S) k.schluessel = S; k.adresse = "wss://" + D;
  fs.writeFileSync(K, JSON.stringify(k, null, 2), { mode: 0o600 });'
chown -R frangor:frangor "$ORDNER"; chmod 750 "$ORDNER"; chmod 600 "$KONFIG"

sag '5/6  Dienst und Verschlüsselung'
cat > /etc/systemd/system/frangor.service <<EOF
[Unit]
Description=Frangor-Mehrspieler-Server
After=network-online.target
Wants=network-online.target

[Service]
User=frangor
WorkingDirectory=$ORDNER
ExecStart=$NODE $ORDNER/frangor-start.js --lauschen 127.0.0.1
Restart=always
RestartSec=3
TimeoutStopSec=20
KillMode=mixed
NoNewPrivileges=true
ProtectSystem=strict
ProtectHome=true
PrivateTmp=true
ReadWritePaths=$ORDNER

[Install]
WantedBy=multi-user.target
EOF
cat > /usr/local/bin/frangor-update <<EOF
#!/bin/sh
# Neueste Fassung des Frangor-Servers von GitHub holen und wechseln (von einrichten.sh angelegt)
[ "\$(id -u)" = 0 ] || exec sudo "\$0"
cd $ORDNER && exec runuser -u frangor -- $NODE $ORDNER/frangor-start.js --aktualisieren
EOF
chmod 755 /usr/local/bin/frangor-update
mkdir -p /etc/caddy
cat > /etc/caddy/frangor.caddy <<EOF
$DOMAIN {
	reverse_proxy 127.0.0.1:8787
}
EOF
touch /etc/caddy/Caddyfile
if ! grep -q 'import /etc/caddy/frangor.caddy' /etc/caddy/Caddyfile; then
  cp /etc/caddy/Caddyfile "/etc/caddy/Caddyfile.vor-frangor"
  printf '\nimport /etc/caddy/frangor.caddy\n' >> /etc/caddy/Caddyfile
fi
if command -v ufw >/dev/null && ufw status | grep -q 'Status: active'; then ufw allow 80/tcp >/dev/null; ufw allow 443/tcp >/dev/null; fi
# Protokoll des Servers höchstens 30 Tage aufheben: So steht es in der Datenschutzerklärung
mkdir -p /etc/systemd/journald.conf.d
printf '[Journal]\nMaxRetentionSec=30day\n' > /etc/systemd/journald.conf.d/frangor.conf
systemctl restart systemd-journald
systemctl daemon-reload
systemctl enable --quiet frangor caddy
SEIT=$(date '+%F %T')
systemctl restart frangor
systemctl reload-or-restart caddy

sag '6/6  Prüfen'
OK=''
for _ in $(seq 1 30); do if curl -fsS --max-time 5 http://127.0.0.1:8787/lebt >/dev/null 2>&1; then OK=1; break; fi; sleep 1; done
[ -n "$OK" ] || { journalctl -u frangor -n 30 --no-pager; halt 'Der Server antwortet nicht. Die letzten Zeilen stehen oben.'; }
echo 'Der Server läuft.'
sleep 3
if journalctl -u frangor --since "$SEIT" --no-pager 2>/dev/null | grep -q 'Server-Schlüssel ist ungültig'; then
  halt 'Der Server-Schlüssel ist falsch oder wurde ausgeschaltet. Dieselbe Zeile noch einmal ausführen und den richtigen einfügen.'
fi
OK=''
for _ in $(seq 1 30); do if curl -fsS --max-time 5 "https://$DOMAIN/lebt" >/dev/null 2>&1; then OK=1; break; fi; sleep 2; done
if [ -n "$OK" ]; then echo 'Er ist auch von außen erreichbar.'; else
  echo "Unter https://$DOMAIN ist er noch nicht erreichbar. Meist sind die Ports 80 und 443 in der Firewall des Anbieters zu"
  echo '(bei Infomaniak im Manager beim Server unter „Firewall“ freigeben) oder die Domain zeigt noch nicht hierher.'
  echo 'Danach geht es von selbst, dieses Skript muss nicht noch einmal laufen.'
fi
cat <<EOF

Fertig.
  Verwaltung (mit deinem Frangor-Admin-Konto):  https://$DOMAIN/verwaltung
  Was der Server gerade tut:                    sudo journalctl -u frangor -f
  Neu starten:                                  sudo systemctl restart frangor
  Neue Fassung von GitHub holen:                frangor-update
Von selbst aktualisiert sich der Frangor-Server nie.
EOF
