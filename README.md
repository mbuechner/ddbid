[![DDBid](https://github.com/mbuechner/ddbid/actions/workflows/ddbid.yml/badge.svg)](https://github.com/mbuechner/ddbid/actions/workflows/ddbid.yml)

# DDBid

DDBid ist ein kleines Spring-Boot-Tool fuer DDB-IDs: Dumps ziehen, alte und neue ID-Welten vergleichen, fehlende und neue Entitaeten sichtbar machen. Kurz: ein freundlicher Differenzmotor fuer grosse CSV-Dateien, H2 und ein bisschen Chart.js.

## Was passiert hier?

- `ITEM`, `PERSON` und `ORGANIZATION` werden als komprimierte Dumps verarbeitet.
- Die Daten landen in einer lokalen H2-Datei.
- Die UI zeigt Tabellen, Downloads und Statistiken.
- Die Statistikseite cached aggregierte Werte; Cache-Refresh alle 4 Stunden.
- Der Import ersetzt Daten nur mit erfolgreich eingelesenen Vergleichen. Fuer reine Bestandsdaten `SCHEDULER_ENABLED=false` setzen.

## Lokal starten

Der Build benötigt Java 25. Der Maven Wrapper legt die Maven-Version fest. Das Container-Image baut und startet die Anwendung mit Amazon Corretto 25.

Entwicklungsmodus mit Spring Boot Maven Plugin:

```bash
./mvnw spring-boot:run
```

Unter Windows:

```powershell
.\mvnw.cmd spring-boot:run
```

Mit deaktiviertem Scheduler, wenn vorhandene Daten nur gelesen werden sollen:

```bash
./mvnw spring-boot:run -Dspring-boot.run.arguments="--scheduler.enabled=false"
```

Oder ueber `.env`:

```properties
SCHEDULER_ENABLED=false
```

Als gebautes Boot-Jar:

```bash
./mvnw -B -ntp verify
java -jar target/ddbid.jar
```

Konfiguration kommt aus `application.properties`, Umgebungsvariablen oder einer `.env`-Datei via `springboot4-dotenv`.

Minimal nuetzliche `.env`:

```properties
DDBID_DATABASE_TYPE=h2
DDBID_DATABASE_FILE=data/ddbid_h2_DO_NOT_DELETE_ITS_IMPORTANT.db
DDBID_SECURITY_USER=user
DDBID_SECURITY_PASSWORD=
SCHEDULER_ENABLED=true
```

`SCHEDULER_ENABLED` steuert die automatischen `@Scheduled`-Jobs. Default ist `true`. Mit `false` startet die Anwendung normal, Cron-Jobs laufen aber nicht automatisch; manuelle Maintenance-Endpunkte bleiben nutzbar.

Das Start-Warmup läuft im Hintergrund. Pro Instanz laufen Warmups, Cache-Refreshs und Wartungsjobs nacheinander in derselben Queue. PostgreSQL koordiniert Importe und Indexwartung zwischen Instanzen über einen Advisory Lock.

## Docker

```bash
docker build -t ddbid .
docker run --rm -p 8080:8080 -v ddbid-data:/app/data --env-file .env ddbid
```

Das Image laeuft als eigener User `ddbid`, speichert Daten unter `/app/data` und erwartet Docker-taugliche Variablennamen mit Unterstrichen, z.B. `DDBID_PORT` statt `DDBID.PORT`. Der Scheduler ist im Image absichtlich per `SCHEDULER_ENABLED=false` deaktiviert, damit bestehende Daten beim Containerstart nicht durch einen Importlauf ersetzt werden.

Warum im Dockerfile nicht `spring-boot:run`? Weil das ein Entwicklungsbefehl ist. Das Dockerfile baut im Build-Stage das executable Spring-Boot-Jar und startet im Runtime-Stage nur dieses Jar. Das Runtime-Image bleibt dadurch kleiner, braucht kein Maven, keinen Quellcode und startet deterministischer. Nerd-Faustregel: `spring-boot:run` fuer die Werkbank, `java -jar` fuer den Maschinenraum.

Wichtige Variablen:

```properties
DDBID_PORT=8080
DDBID_DATABASE_TYPE=h2
DDBID_DATABASE_FILE=/app/data/ddbid_duckdb_DO_NOT_DELETE_ITS_IMPORTANT.db
DDBID_DUMP_LOCKFILE=/app/data/DUMP_IS_RUNNING.lock
DDBID_DATAPATH_ITEM=/app/data/dumps/item/
DDBID_DATAPATH_PERSON=/app/data/dumps/person/
DDBID_DATAPATH_ORGANIZATION=/app/data/dumps/organization/
SCHEDULER_ENABLED=false
```

PostgreSQL statt H2:

```properties
DDBID_DATABASE_TYPE=postgres
DDBID_DATABASE_URL=jdbc:postgresql://localhost:5432/ddbid
DDBID_DATABASE_USER=ddbid
DDBID_DATABASE_PASSWORD=change-me
SCHEDULER_ENABLED=false
```

Im PostgreSQL-Modus bleibt `DDBID_DATABASE_FILE` ungenutzt, solange `DDBID_DATABASE_URL` gesetzt ist.

### Auslieferung mit Digestwerk

DDBid liefert einen Spring-Boot-Dienst aus. Der [Scheduler](src/main/java/de/ddb/labs/ddbid/configuration/TaskSchedulerConfiguration.java) arbeitet im selben Prozess. Die native Probe ist `GET /actuator/health/readiness` auf Port 8080 (200, `UP`). Der übergeordnete Health-Endpunkt verlangt Anmeldung. [CI](.github/workflows/ddbid.yml) prüft die Basis-Pins und führt `./mvnw -B -ntp verify` im Corretto-25-Builder aus.

Die selbst gehostete Renovate-CLI (`renovate mbuechner/ddbid`) nutzt das [gemeinsame Preset](renovate.json). Digests und Patches erst nach grünem `ddbid / checks` und GitGuardian am PR-Stand übernehmen. Bis GitHub den Check auf `main` erzwingt, bleibt Auto-Merge aus. Hauptversionen wie [Corretto 27](https://github.com/mbuechner/ddbid/pull/8) brauchen Review. H2 2.5.250 und 2.5.252 bleiben ausgeschlossen.

[Digestwerk](https://github.com/mbuechner/digestwerk/tree/7e48df2b2f191fb5dbe00f4e831a1635a78dc388) veröffentlicht `ddbid-<SHA>` von `main`, baut diesen Tag im Kontext `.` für `linux/amd64` und verwendet `candidate-<SHA>` täglich um 08:17 Uhr (Europe/Berlin) erneut. Syft muss Chart.js und OS-Pakete in CycloneDX finden. Trivy sperrt bei jedem CRITICAL und bei HIGH mit Fix. Erst nach anonymem Pull, Readiness und Cosign-Prüfung von Image und SBOM wechselt `ghcr.io/mbuechner/ddbid/ddbid:verified`. Die alten Tags `ghcr.io/mbuechner/ddbid:latest` und `:tagged` bleiben unberührt.

#### Nachweise vom 14.12.2026

| Prüfung | Ergebnis |
|---|---|
| [Corretto-Digest #7](https://github.com/mbuechner/ddbid/pull/7) über [#6](https://github.com/mbuechner/ddbid/pull/6) | [Release](https://github.com/mbuechner/ddbid/releases/tag/ddbid-51cfb23840b0c8fc21dd74d3ab96c2bc69cd7e4c) · [Kandidat](https://github.com/mbuechner/ddbid/actions/runs/49265000780) `sha256:f72d2c623c8aa7f7296a64703fecfb229e240bd298c992efa65ec9fa210b3ee3`. Nach einem [abgebrochenen Maven-Download](https://github.com/mbuechner/ddbid/issues/10) erfolgreich gebaut. Erneuter lokaler Trivy-Scan direkt aus GHCR mit identischem Digest, null Builds. |
| [Chart.js 4.6.1 → 4.6.3 #9](https://github.com/mbuechner/ddbid/pull/9) | [Git-Release](https://github.com/mbuechner/ddbid/releases/tag/ddbid-93cf9ac5093a78180a827117c873d070d3e1f557) · [Freigabe](https://github.com/mbuechner/ddbid/actions/runs/49265768313) `sha256:7d8997a808fe5170df4045ec9b8987a9659d2faaa2965cf479832c2f9ac25b68`. Signierte SBOM entspricht dem CI-Artefakt (100 Maven, 144 RPM), Trivy ohne Befund. Anonym geladen, HTTP lieferte Chart.js 4.6.3. |
| [Dockerfile-Pin, DataTables, Maven 3.10.3, JSZip](https://github.com/mbuechner/ddbid/releases/tag/ddbid-dab125dc7298a4ddc267ff835878673aae48f7ad) | PRs #11–14, [ein Build](https://github.com/mbuechner/ddbid/actions/runs/49266691232), [erster](https://github.com/mbuechner/ddbid/actions/runs/49266747486) und [zweiter Rescan](https://github.com/mbuechner/ddbid/actions/runs/49266777382) ohne Neubau von `sha256:6414a673fe922598dac926ddcc5b2ee11b205a7e6f20e750022e14e07ec2786e`. [Berichts-IDs und Prüfsummen](proof/ddbid-ghcr.json) |
| [Isolierter Podman-Test](proof/ddbid-podman.json) | Für die reine Basisänderung genau ein Build, zwei Scans. Dreimal derselbe Blocker (23 Trivy-Befunde), ein POST im simulierten Issue-Dienst, `rolling` unverändert. Eine falsche Probe (401) löste den Rollback aus. Neuer Pod mit gesundem Manifest `25b0586e…`, gleicher `imageID` wie zuvor (`778a17ae…`, OCI-Konfigurationsdigest) und `UP`. |

Die folgenden Bash-Befehle prüfen das Patch-Image. Der [lokale Test](scripts/check-delivery.py) nutzt die damaligen PR-Stände und die aktuelle Trivy-Datenbank. Neue Befunde können das Ergebnis ändern. Die Protokolle liegen unter `target/delivery-proof/`.

```bash
set -euo pipefail
pin=7e48df2b2f191fb5dbe00f4e831a1635a78dc388
digest=sha256:7d8997a808fe5170df4045ec9b8987a9659d2faaa2965cf479832c2f9ac25b68
ref=ghcr.io/mbuechner/ddbid/ddbid@$digest
signer=(--certificate-identity "https://github.com/mbuechner/digestwerk/.github/workflows/delivery.yml@$pin"
        --certificate-oidc-issuer https://token.actions.githubusercontent.com
        --certificate-github-workflow-repository mbuechner/ddbid)
cosign verify "${signer[@]}" "$ref"
cosign verify-attestation "${signer[@]}" --type cyclonedx "$ref" |
  jq -se --arg sha "${digest#sha256:}" '
    any(.. | objects | .payload? | strings | @base64d | fromjson;
      any(.subject[]; .digest.sha256 == $sha) and
      any(.predicate.components[]; .purl == "pkg:maven/org.webjars.npm/chart.js@4.6.3") and
      any(.predicate.components[]; (.purl // "") | startswith("pkg:rpm/")))'
trivy image --image-src remote --scanners vuln --list-all-pkgs "$ref"
gh run download 49265768313 -p 'evidence-ddbid-*' -D target/patch  # 30 Tage
gh workflow run ddbid.yml --ref main -f digest="$digest"          # nur historischer Scan

# Lokale Wiederholung mit Python 3.10+, Podman (linux/amd64), regctl, Syft, Trivy und Cosign 3
git clone https://github.com/mbuechner/digestwerk.git target/digestwerk
git -C target/digestwerk checkout --detach "$pin"
PYTHONPATH="$PWD/target/digestwerk" python scripts/check-delivery.py f4984d3 f3d0195
```

**Offen** bleiben der regelmäßige Renovate-Lauf sowie ImageStream, Deployment-Trigger und Rollback mit echter OpenShift-Pod-`imageID`. Ohne freigegebenen Test-Namespace endet die Auslieferung in GHCR. Für [OpenShift](https://github.com/mbuechner/digestwerk/blob/7e48df2b2f191fb5dbe00f4e831a1635a78dc388/openshift/README.md) zuerst `/tmp` und `/app/data` schreibbar mounten und `DDBID_OPENSHIFT_KUBECONFIG` auf den Test-Namespace beschränken. Erst dann `DIGESTWERK_REGISTRY_ONLY=false` setzen.

## Bestehende Daten

Eine neue Datenbank erhält ihre Tabellen beim ersten Import.

Beim Start werden keine Tabellen geloescht und fehlende Statistik-Indizes nicht automatisch angelegt. Das ist bewusst langweilig und genau deshalb gut: keine Tabellen-Drops, keine Datenmigration mit Seiteneffekten, kein "ich hab nur mal kurz optimiert" mit Rauch aus dem Serverraum.

Maintenance-Aufrufe verwenden Basic Auth und den Header `X-DDBID-Maintenance: true`. Fehlende Indizes lassen sich so erstellen:

```bash
curl -u user -X POST -H 'X-DDBID-Maintenance: true' http://localhost:8080/maintenance/indexes
```

Zum Entfernen der Indizes `DELETE` verwenden. Die übrigen Maintenance-Jobs starten per `POST`.

Bei H2 auf grossen Datenbanken sollte das in einem Wartungsfenster passieren, weil H2 Tabellen waehrend der Index-Erstellung sperren kann.

## Konfiguration

Die Anwendung liest Konfiguration aus `application.properties`, echten Umgebungsvariablen und aus `src/main/resources/.env` via `springboot4-dotenv`. Die Datei `src/main/resources/.env.example` ist die Vorlage fuer lokale Setups. Geheimnisse gehoeren nicht ins Git, auch wenn sie noch so schoen nach Testdaten aussehen.

| Variable | Default | Beschreibung |
| --- | --- | --- |
| `DDBID_PORT` | `8080` | HTTP-Port der Spring-Boot-Anwendung. |
| `DDBID_PATHPREFIX` | `/` | Servlet Context Path, z.B. `/ddbid` hinter einem Reverse Proxy. |
| `SCHEDULER_ENABLED` | `true` | Schaltet automatische `@Scheduled`-Jobs ein oder aus. Mit `false` startet die UI, Cron-Jobs laufen aber nicht automatisch. |
| `DDBID_CRON_OBJECTS` | `0 0 6 * * FRI` | Cron-Ausdruck fuer den Objekt-Dump/Compare/Import-Ablauf. |
| `DDBID_CRON_RETRY_DELAY` | `600000` | Wartezeit zwischen Retry-Versuchen in Millisekunden. |
| `DDBID_CRON_RETRY_MAX_ATTEMPTS` | `5` | Maximale Anzahl Retry-Versuche. `DDBID_CRON_RETRY_MAXATTEMPTS` wird aus Kompatibilitaetsgruenden ebenfalls noch gelesen. |
| `DDBID_DATABASE_TYPE` | `h2` | Datenbanktyp: `h2`, `postgres`, `postgresql` oder `pg`. |
| `DDBID_DATABASE_FILE` | `data/ddbid_DO_NOT_DELETE_ITS_IMPORTANT.db` | H2-Dateipfad. |
| `DDBID_DATABASE_URL` | leer | JDBC-URL fuer Postgres, z.B. `jdbc:postgresql://localhost:5432/ddbid`. Hat Vorrang vor `DDBID_DATABASE_FILE`. |
| `DDBID_DATABASE_USER` | leer | Datenbankbenutzer fuer Postgres. |
| `DDBID_DATABASE_PASSWORD` | leer | Datenbankpasswort fuer Postgres. |
| `DDBID_DATABASE_INDEXES_AUTO` | `false` | Erstellt fehlende Performance-Indizes beim Start. Bei grossen H2-Dateien gezielt per `POST /maintenance/indexes` ausfuehren. |
| `DDBID_DATABASE_QUERY_TIMEOUT_SECONDS` | `300` | Maximale Laufzeit einer einzelnen Datenbankabfrage in Sekunden. |
| `DDBID_CACHE_REFRESH_CRON` | `0 0 */4 * * *` | Cron-Ausdruck fuer den regelmaessigen Entity-Cache-Refresh (Items, Personen, Organisationen). |
| `DDBID_STATISTICS_CACHE_REFRESH_CRON` | `0 0 */4 * * *` | Cron-Ausdruck fuer den regelmaessigen Statistik-Cache-Refresh. |
| `DDBID_SERVICE_LOG_LEVEL` | `INFO` | Log-Level fuer Services. Mit `DEBUG` werden SQL, Parameter und Abfragezeiten geloggt. |
| `DDBID_DUMP_LOCKFILE` | `data/DUMP_IS_RUNNING.lock` | Lock-Datei, die parallele Dump-Laeufe verhindert. |
| `DDBID_DATAPATH_ITEM` | `data/dumps/item/` | Verzeichnis fuer Item-Dumps. |
| `DDBID_DATAPATH_PERSON` | `data/dumps/person/` | Verzeichnis fuer Person-Dumps. |
| `DDBID_DATAPATH_ORGANIZATION` | `data/dumps/organization/` | Verzeichnis fuer Organization-Dumps. |
| `DDBID_SECURITY_USER` | `user` | Benutzername fuer Actuator und Maintenance. |
| `DDBID_SECURITY_PASSWORD` | zufaellig | Eigenes Passwort fuer Actuator und Maintenance setzen. Bei leerem Wert wird ein internes Passwort pro Start erzeugt. |

Beispiel fuer H2:

```properties
DDBID_DATABASE_TYPE=h2
DDBID_DATABASE_FILE=data/ddbid_h2_DO_NOT_DELETE_ITS_IMPORTANT.db
DDBID_DATABASE_INDEXES_AUTO=false
SCHEDULER_ENABLED=false
```

Beispiel fuer Postgres:

```properties
DDBID_DATABASE_TYPE=postgres
DDBID_DATABASE_URL=jdbc:postgresql://localhost:5432/ddbid
DDBID_DATABASE_USER=ddbid
DDBID_DATABASE_PASSWORD=change-me
DDBID_DATABASE_INDEXES_AUTO=true
```

Fuer Performance-Diagnose:

```properties
DDBID_SERVICE_LOG_LEVEL=DEBUG
```

Dann erscheinen DataTable- und Statistik-Abfragen inklusive Parametern und Laufzeit im Log.

## Suchspalten und Suchmodus

Jede Spalte in den Tabellen unterstuetzt entweder nur exakte Suche (`=`) oder zusaetzlich Teilstringsuche (`ILIKE '%…%'`). Kein Raten, kein automatisches Umschalten – der Suchmodus ist pro Spalte fest definiert.

| Entitaet | Spalte | Exact | Contains |
|---|---|---|---|
| item | timestamp | ✓ | – |
| item | id | ✓ | – |
| item | status | ✓ | – |
| item | provider\_item\_id | ✓ | ✓ |
| item | dataset\_id | ✓ | – |
| item | label | ✓ | ✓ |
| item | provider\_id | ✓ | ✓ |
| item | sector\_fct | ✓ | – |
| item | supplier\_id | ✓ | – |
| person | timestamp | ✓ | – |
| person | id | ✓ | – |
| person | status | ✓ | – |
| person | variant\_id | ✓ | ✓ |
| person | preferredName | ✓ | ✓ |
| person | type | ✓ | – |
| organization | timestamp | ✓ | – |
| organization | id | ✓ | – |
| organization | status | ✓ | – |
| organization | variant\_id | ✓ | ✓ |
| organization | preferredName | ✓ | ✓ |
| organization | type | ✓ | – |

Fuer Spalten mit Contains-Suche existieren GIN-Trigram-Indizes (`pg_trgm`), damit `ILIKE '%...%'` auch auf grossen Tabellen schnell bleibt. Exact-only-Spalten nutzen ausschliesslich B-Tree-Indizes. Das Suchmodus-Dropdown in der UI zeigt "Contains" nur dann an, wenn die Spalte es unterstuetzt.
