# SFTP to Microsoft 365

Ein R-Prototyp zur Übertragung von ZIP-Dateien von einem SFTP-Server in ein Microsoft-365-Laufwerk. Das Skript durchsucht Quellordner rekursiv und legt Dateien nach dem aus dem Dateinamen abgeleiteten Jahr ab.

Der vorhandene Code verwendet Microsoft Graph und adressiert das persönliche Laufwerk eines Benutzers über `/users/{user}/drive`. Eine eigenständige Auswahl von SharePoint-Sites oder Dokumentbibliotheken ist nicht implementiert.

## Ablauf

1. Microsoft-Graph-Zugriff über `AzureAuth` anfordern.
2. SFTP-Verzeichnisse durchsuchen und ZIP-Dateien auswählen.
3. Das Jahr aus den vier Ziffern unmittelbar vor `.zip` ableiten; andernfalls `UNKNOWN` verwenden.
4. Bereits vorhandene Zieldateien anhand von Jahr und Dateiname überspringen.
5. Die übrigen Dateien herunterladen und in das Ziellaufwerk hochladen.

## Installation

```r
install.packages(c("httr", "AzureAuth", "jsonlite", "curl"))
```

## Konfiguration

| Umgebungsvariable | Zweck |
| --- | --- |
| `TENANT_ID` | Microsoft-Entra-Tenant |
| `APP_ID` | ID der registrierten Anwendung |
| `SECRET_ID` | Client-Secret-Wert für die Anwendung |
| `EMAIL` | Benutzerkennung des Ziellaufwerks |
| `BASE_FOLDER` | Zielpfad relativ zum Stamm des Laufwerks |
| `SFTP_URL` | SFTP-Quellverzeichnis, einschließlich abschließendem Schrägstrich |
| `DATA_PW` | SFTP-Zugangsdaten im Format `benutzer:passwort` |

Die Anwendung benötigt die zum Ziellaufwerk passenden Graph-Berechtigungen. Der aktuelle Code verwendet `authorization_code`; die Anmeldung muss für die jeweilige Umgebung eingerichtet werden.

Zugangsdaten als Umgebungsvariablen oder in einer lokalen `.Renviron` hinterlegen. Die Datei ist von Git ausgeschlossen.

## Ausführung

```bash
Rscript script.R
```

**Ein Lauf überträgt echte Dateien.** Eine Vorschaufunktion ist nicht implementiert. Die Zielordner und Zugriffsrechte müssen vor dem Einsatz geprüft werden.

Der [GitHub-Actions-Workflow](.github/workflows/main.yml) erwartet dieselben Variablennamen als Repository-Secrets und ist für einen täglichen Start um 14:00 UTC sowie manuelle Starts konfiguriert. Ein erfolgreicher unbeaufsichtigter Betrieb ist mit diesem Stand noch nicht nachgewiesen.

## Grenzen

- Gleichnamige Dateien desselben Jahres aus verschiedenen Quellordnern führen vor dem ersten Upload zu einem Fehler. Die Quellnamen müssen vor dem nächsten Lauf eindeutig gemacht werden.
- Die Verzeichnisanalyse erwartet das Unix-Langformat. Symbolische Links werden übersprungen; Leerzeichen in Dateinamen werden unterstützt.
- Jede Datei wird vor dem Upload vollständig in den Arbeitsspeicher geladen.
- Ein vorhandener Dateiname wird nicht auf geänderten Inhalt geprüft.
- Fehler bei Existenzprüfung und Upload brechen den Lauf ab. Eine automatische Wiederholungslogik fehlt.

## Tests

Die Tests verwenden simulierte SFTP- und Graph-Antworten. Sie melden sich nicht an und übertragen keine Dateien:

```bash
Rscript tests/test_transfer.R
```
