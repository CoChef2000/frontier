# Frangor-Server

Hier liegt immer die neueste Fassung des Mehrspieler-Servers. Welche das ist, steht in [`version.json`](version.json).

Der Server aktualisiert sich **nie von selbst**, nur mit dem Befehl `frangor-update`.

## Zum ersten Mal auf den Server bringen

Du brauchst einen Server mit Ubuntu (ab 22.04) oder Debian (ab 12) und den Server-Schlüssel. Er beginnt mit `frs_`, du bekommst ihn vom Betreiber von Frangor.

1. In der Firewall des Anbieters die Ports **80** und **443** (TCP) freigeben. Port 22 muss für die Anmeldung offen bleiben.
2. Auf dem Server anmelden, bei Ubuntu zum Beispiel so: `ssh -i "Pfad zur Schlüsseldatei" ubuntu@IP-ADRESSE`
3. Diese Zeile einfügen und Enter drücken:
   ```
   curl -fsSLO https://raw.githubusercontent.com/CoChef2000/frontier/main/server/einrichten.sh && sudo bash einrichten.sh
   ```
4. Bei der Frage nach der Domain einfach Enter drücken. Danach den Server-Schlüssel einfügen und Enter drücken.
5. Steht am Ende „Fertig.“, läuft der Server. Er startet auch nach einem Neustart des Rechners von selbst.

## Neue Fassung aufspielen

Auf dem Server anmelden und eingeben:

```
frangor-update
```

Er holt die neueste Fassung aus diesem Ordner, prüft sie, wechselt und beobachtet sie eine Minute. Läuft sie nicht, geht er zur alten zurück. Laufende Partien gehen weiter.

## Neue Fassung auf GitHub hochladen

1. `Frangor-Server.zip` in einen **neuen, leeren** Ordner entpacken.
2. [Diesen Ordner zum Hochladen öffnen](https://github.com/CoChef2000/frontier/upload/main/server) und **alle** entpackten Dateien auf einmal hineinziehen.
3. Unten auf „Commit changes“ drücken und 10 Minuten warten. Erst dann `frangor-update` ausführen.

`frontier-server.json` enthält den Schlüssel und darf nie hochgeladen werden.

## Was im Ordner des Servers liegt

- `frontier-server.json`: Schlüssel und Einstellungen
- `partien/`: Sicherungen laufender Partien
- `ergebnisse/`: Ergebnisse, die noch auf die Datenbank warten. Sie werden von selbst nachgereicht, auch nach Tagen. **Nie löschen**, beim Umzug auf einen anderen Rechner mitnehmen.
- `ergebnisse/fehlerhaft/`: Ergebnisse, die die Datenbank endgültig abgelehnt hat. Wie viele das sind, steht in der Verwaltung unter „Zustand“.
