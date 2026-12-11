# M321 — Chat-App (Klasse IT3b)

Lernprojekt zum Modul **M321 Verteilte Systeme / Microservices**. Wir bauen gemeinsam eine
Chat-Anwendung aus mehreren Services, die über einen Message Broker miteinander reden und mit
docker-compose gestartet werden.

## Für Lernende: so startest du

1. Dieses Repository **forken** (Button «Fork» oben rechts).
2. Deinen Fork klonen:
   ```bash
   git clone https://github.com/<dein-benutzername>/it3b-m321.git
   cd it3b-m321
   ```
3. Voraussetzungen installieren: **Java 21**, **Maven**, **Docker Desktop**, **Git**.
4. Die Planung lesen (siehe unten) — erst verstehen, dann programmieren.

Alle Aufgaben werden in **deinem Fork** gelöst. Das Original-Repository bleibt die Referenz.

## Was gebaut wird

| Baustein | Technologie | Aufgabe |
|---|---|---|
| chat-service | Spring Boot 3, Java 21 | REST-API, liefert Nachrichten live per SSE, prüft das Login-Token |
| batch-writer | Spring Boot 3, Java 21 | Einziger Schreiber in die Datenbank, speichert Nachrichten gebündelt |
| rabbitmq | RabbitMQ 4 Management | Flüchtige Live-Kopie über den Fanout-Exchange `chat.delivery`; kein Host-Port |
| gateway | nginx | Einziger nach aussen offener Port, Reverse Proxy |
| keycloak | Keycloak | Login (OIDC) |
| kafka | Apache Kafka | Message Broker zwischen den Services (Topics `chat.persist` und `chat.dlq`) |
| postgres | PostgreSQL | Speichert den Chat-Verlauf |
| Web-UI | React | Browser-Client |
| Desktop-UI | JavaFX | Zweiter Client gegen dieselbe API |

Alles unterhalb des Gateways läuft in einem internen Docker-Netzwerk und ist von aussen nicht
erreichbar.

## Dokumente

- [`PLANUNG.md`](PLANUNG.md) — Stack, Architektur, Nachrichtenfluss, Datenmodell, offene Punkte.
  Das ist die Grundlage für alles Weitere.
- [`docs/design/2026-08-28-chat-app-architektur.html`](docs/design/2026-08-28-chat-app-architektur.html)
  — grafische Fassung der Architekturdiagramme, lokal im Browser öffnen (funktioniert ohne Internet).
- [`docs/plan/2026-09-04-chat-service-bootstrap.md`](docs/plan/2026-09-04-chat-service-bootstrap.md)
  — Schritt-für-Schritt-Plan für den ersten Service: Projekt anlegen, Datenbank und Kafka
  anbinden, Nachrichten lesen und senden. Jeder Schritt mit Test.
- [`docs/spec-batch-writer.md`](docs/spec-batch-writer.md)
  — **Spezifikation des `batch-writer`**: Vertrag des Topics, Verhalten in jedem Fehlerfall,
  Datenmodell, Umgebungsvariablen und messbare Abnahmekriterien.
- [`docs/plan-batch-writer.md`](docs/plan-batch-writer.md)
  — **Umsetzungsplan des `batch-writer`**: Aufgaben in Bau-Reihenfolge, jede mit Test und Commit.
- [`docs/superpowers/specs/2026-09-11-batch-service-design.md`](docs/superpowers/specs/2026-09-11-batch-service-design.md)
  — frühere Fassung des Designs (damals noch `batch-service`): Einzel- und Paketstufe, Fehlerklassen.
- [`docs/plan/2026-09-11-batch-service.md`](docs/plan/2026-09-11-batch-service.md)
  — der Plan dazu, mit der Messung einzeln gegen gebündelt.
- [`CLAUDE.md`](CLAUDE.md) — Codestil-Regeln für dieses Projekt. Gelten auch für dich.
- `docs/skizze-architektur.heic` — die Handskizze aus dem Unterricht, von der die Planung ausgeht.

## Codestil, kurz

Der Massstab ist: **kann eine lernende Person jede Zeile vorlesen und sagen, was sie tut?**

- Eine Anweisung pro Zeile, Zwischenresultate in benannte Variablen.
- `for`-Schleife statt Stream, `if` statt verschachteltem Ternary.
- Sprechende Namen in ganzen Wörtern.
- Über jeder Methode ein bis zwei Sätze: was sie tut und warum es sie gibt.
- Kommentare auf Deutsch, als Erklärung an eine Mitlernende.

Die vollständigen Regeln stehen in [`CLAUDE.md`](CLAUDE.md).

## Stand

| Baustein | Stand |
|---|---|
| `chat-service` | läuft: `POST /messages` schreibt dieselbe Nachricht an Kafka und RabbitMQ; `GET /messages` liest den Verlauf; `GET /stream?roomId=…` liefert SSE mit Replay |
| `batch-writer` | läuft: speichert gebündelt in PostgreSQL, Dead-Letter-Topic `chat.dlq`, überlebt Datenbankausfälle |
| `kafka`, `rabbitmq`, `postgres` | laufen im Compose, kein Port nach aussen |
| Web-UI, Keycloak, Gateway | noch nicht gebaut — siehe `PLANUNG.md`, Abschnitt 5 |

## Ausprobieren

Voraussetzung: Docker läuft. Java und Maven braucht es nur für die Tests.

1. `cp .env.example .env`
2. `docker compose up -d --build` — startet `postgres`, `kafka`, `rabbitmq`, `chat-service` und `batch-writer`.
3. Eine Nachricht senden. Kein Dienst veröffentlicht einen Port, der Aufruf läuft deshalb von
   innen durch das Netz `chat-net`:

   ```bash
   docker compose exec -T postgres sh -c "wget -q -O- --header='Content-Type: application/json' \
     --post-data='{\"roomId\":\"11111111-1111-1111-1111-111111111111\",\"sender\":\"lernende1\",\"text\":\"Hallo\"}' \
     http://chat-service:8080/messages"
   ```

4. Nachschauen, ob sie gespeichert wurde:

   ```bash
   docker compose exec -T postgres psql -U chat -d chat -c "SELECT sender, text FROM message ORDER BY sent_at DESC LIMIT 5"
   ```

5. Tests: `mvn clean test` im Projektwurzelverzeichnis. Die Tests starten ihre eigene Datenbank
   und ihren eigenen Broker (Testcontainers), der Stack oben muss dafür nicht laufen.
6. Die Szenarien der Bewertung prüfen: `scripts/szenarien.sh alle`

### Live-Zustellung und Wiederverbindung

Der SSE-Endpunkt gehört zu einem Raum. Öffne den Stream in einem Terminal; der Aufruf läuft aus
dem internen Netz, weil kein Anwendungsport am Host veröffentlicht ist:

```bash
docker compose exec -T postgres sh -c "wget -qO- 'http://chat-service:8080/stream?roomId=11111111-1111-1111-1111-111111111111'"
```

In einem zweiten Terminal dieselbe Raum-ID an `POST /messages` senden (Schritt 3 oben). Der Stream
zeigt pro Nachricht ein SSE-Ereignis mit `id` und JSON-`data`. Eine andere `roomId` darf in diesem
Stream nicht erscheinen. Zum Testen von zwei Service-Instanzen:

```bash
docker compose up -d --scale chat-service=2
docker compose exec rabbitmq rabbitmqctl list_queues name exclusive auto_delete messages_ready messages_unacknowledged
```

Jede Instanz erhält eine eigene exklusive, automatisch gelöschte Queue. Für eine Wiederverbindung
`Last-Event-ID: <Nachrichten-ID>` mitsenden; der lokale Replay-Puffer liefert die folgenden
Nachrichten in Reihenfolge und wechselt danach zum Live-Stream. Eine unbekannte, abgelaufene oder
raumfremde ID ergibt HTTP 410; der Client muss den gespeicherten Verlauf neu laden. Der Puffer hält
bis zu 5000 Live-Nachrichten pro Instanz.

Die Live-Queue verwirft bei Überlauf die ältesten wartenden Kopien. Mit `prefetch=1` bleiben bis zu
999 Nachrichten wartend und höchstens eine beim Consumer unbestätigt. Das begrenzt den gemessenen
Gesamtbestand auf 1000. Der Datenpfad ist nicht atomar: Kafka kann eine Nachricht bereits dauerhaft
angenommen haben, wenn RabbitMQ sie ablehnt und der HTTP-Aufruf deshalb 503 liefert. In diesem Fall
kann der Client beim erneuten Senden eine doppelte persistente Nachricht auslösen.

**Abnahmehinweise:** S1: Compose-Konfiguration und Start prüfen. S2: zwei Streams im selben Raum
erhalten dieselbe Nachricht. S3: ein Stream eines anderen Raums erhält sie nicht. S4: nach einer
Trennung mit `Last-Event-ID` Reihenfolge und genau einmalige Zustellung prüfen. S5: unbekannte ID
liefert 410. S6: nach `--scale chat-service=2` existieren zwei exklusive Fanout-Queues. S7: eine
Instanz anhalten, bis ihre Queue die Grenze aus 999 wartenden und einer unbestätigten Nachricht
erreicht; die zweite Instanz muss weiter live liefern. S8: RabbitMQ-Ausfall muss `POST /messages`
mit 503 beantworten; Kafka/RabbitMQ-Teilveröffentlichung ist nicht atomar.
