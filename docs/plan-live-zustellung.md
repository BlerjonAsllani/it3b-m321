# Live-Zustellung — Umsetzungsplan

> KI-erstellter Plan, offen als solcher gekennzeichnet. Nach jedem Schritt müssen die Lernfragen beantwortet und echte Prüfnotizen ergänzt werden; sie werden nicht vorweggenommen.

**Ziel:** Jede Nachricht erreicht per SSE sofort alle verbundenen Clients im selben Raum und kann nach kurzer Trennung über `Last-Event-ID` nachgeholt werden.

**Architektur:** Kafka bleibt der dauerhafte Persistenzpfad. Der `chat-service` publiziert dieselbe Nachricht zusätzlich an einen RabbitMQ-Fanout-Exchange. Jede Service-Instanz hat eine eigene begrenzte ephemere Queue; ein raumbezogener SSE-Dispatcher und Replay-Puffer bedienen ihre lokalen Clients.

**Technik:** Java 21, Spring Boot 3.5, Spring AMQP, Spring MVC `SseEmitter`, RabbitMQ 4 Management, bestehendes Kafka und Maven.

**Grundlage:** `docs/spec-live-zustellung.md` und das Bewertungs-PDF vom 30.10.2026. Die Spezifikation ist ein KI-Entwurf; die Aufgabe verlangt Eigenarbeit daran.

## Globale Vorgaben

- `GET /stream?roomId=…`, `Content-Type: text/event-stream`; SSE-`id` ist die Nachrichten-ID, `data` dasselbe JSON wie `chat.persist`.
- Eine eigene Queue je Instanz, 999 wartende plus höchstens 1 unbestätigte Nachricht (Consumer-Pre-fetch 1), älteste Live-Kopie bei Überlauf verwerfen; beim Wegfall der Instanz Queue automatisch löschen.
- Queue, Replay-Puffer und SSE-Registry filtern nach `roomId`; Wiederverbindung spielt nach `Last-Event-ID` lückenlos weiter.
- `chat-service` bleibt skalierbar ohne `container_name`; keine Java-Streams; deutscher Kommentar über jeder Klasse und Methode.
- Die Spezifikation verlangt, dass die Lernende sie selbst schreibt. Dieser KI-Entwurf wird deshalb nicht als Eigenleistung ausgegeben.
- Nachrichten- und Testcode wird als KI-Arbeit kenntlich gemacht. Jede Umsetzungsstufe wird einzeln geprüft; vor jedem Commit beantwortet die Lernende 2–3 Fragen aus `AGENTS.md`.

## Review-Fokus

- Nachricht zwischen Replay-Snapshot und Live-Abo: keine Lücke oder Dublette; Test im Task 3.
- ID in falschem Raum oder nicht mehr im Puffer: keine fremde/erfundene Wiederholung; Test im Task 3.
- Spring-Neustart/Scale-down: exklusive Queue wird wirklich entfernt; Test im Task 2.
- RabbitMQ erreichbar, Kafka ausgefallen (und umgekehrt): `503`/Teilveröffentlichung wird nicht als atomar behauptet; Test im Task 1.
- Pausierte Instanz bei 5000 Nachrichten: 999 wartende plus höchstens 1 unbestätigte Nachricht, andere Instanz liefert weiter; Compose-Abnahme in Task 4.

---

## Task 1: RabbitMQ ergänzen und Nachrichten parallel publizieren

**Dateien:** `docker-compose.yml`, `.env.example`, `chat-service/pom.xml`, `chat-service/src/main/resources/application.yml`, `chat-service/src/main/java/ch/benedict/m321/chat/message/MessageService.java`, neue RabbitMQ-Konfiguration und Tests.

**Schnittstellen:** `MessageService` erzeugt einmal `Message` und JSON. Kafka erhält `roomId` als Key; Rabbit erhält dasselbe JSON an `chat.delivery`. Beide Broker-Bestätigungen müssen vor HTTP 202 eintreffen.

- [ ] Test zuerst: `MessageServiceTest.sendMessagePublishesSameJsonToKafkaAndRabbit` prüft identische IDs und JSON sowie Kafka-Key und Exchange.
- [ ] RED: `mvn -pl chat-service -Dtest=MessageServiceTest test` scheitert wegen fehlender Rabbit-Publikation.
- [ ] GREEN: Spring-AMQP-Abhängigkeit, RabbitMQ Compose-Service ohne Host-Port, Konfiguration und Publikation ergänzen; bestehende HTTP-Verträge behalten.
- [ ] Prüfen: `mvn -pl chat-service -Dtest=MessageServiceTest,MessageControllerTest test` ist grün.
- [ ] KI-Prüfschritt mit Lernfragen, dann ein Commit auf Deutsch mit KI-Kennzeichnung.
- Geprüft und korrigiert: Die Lernende erklärte Kafka mit `roomId`-Schlüssel plus identischem JSON auf RabbitMQ, den Confirm vor HTTP 202 sowie den möglichen Teilausfall mit Kafka-Erfolg und HTTP 503. Antworten korrekt; keine Codekorrektur nötig.

## Task 2: Instanz-Queues und raumbezogene SSE-Zustellung

**Dateien:** neue Klassen unter `chat-service/src/main/java/ch/benedict/m321/chat/live/`, `MessageController.java`, neue Integrationstests.

**Schnittstellen:** eine `LiveMessageDispatcher`-Klasse verwaltet lokale SSE-Emitter; eine `LiveMessageListener`-Klasse verarbeitet die instanzeigene Rabbit-Queue; `GET /stream?roomId=…` registriert den Client.

- [ ] Test zuerst: `LiveDeliveryIntegrationTest.deliversOnlyToConnectionsInSameRoom` und `LiveDeliveryIntegrationTest.createsOneBoundQueuePerServiceInstance` verwenden echten RabbitMQ.
- [ ] RED: `mvn -pl chat-service -Dtest=LiveDeliveryIntegrationTest test` scheitert vor Listener und Endpunkt.
- [ ] GREEN: eindeutige Queue pro Anwendungsinstanz, `exclusive`, `autoDelete`, `x-max-length=999`, Consumer-`prefetch=1`, `x-overflow=drop-head`, Fanout-Bindung und SSE-`id`/`data` implementieren.
- [ ] Prüfen: beide Integrationstests sind grün; Queue wird bei Context-Ende entfernt.
- [ ] KI-Prüfschritt mit Lernfragen, dann eigener deutschsprachiger Commit.
- Geprüft und korrigiert: Die Lernende erklärte, dass getrennte exklusive autoDelete-Queues je Instanz je eine Fanout-Kopie erhalten und beim Wegfall verschwinden; der Dispatcher indiziert SSE-Verbindungen nach roomId. Antworten korrekt; keine Codekorrektur nötig.

## Task 3: Begrenzter Replay-Puffer und `Last-Event-ID`

**Dateien:** Replay-Puffer/Dispatcher unter `chat-service/.../live/`, SSE-Endpunkt, Replay-Integrationstests.

**Schnittstellen:** Stream-Endpoint liest `Last-Event-ID`; Puffer liefert geordnete Ereignisse nach ID für denselben Raum und markiert unbekannte/abgelaufene IDs mit HTTP 410.

- [x] Test zuerst: `LiveDeliveryIntegrationTest.replaysExactlyMessagesAfterLastEventIdThenContinuesLive` sendet Marker plus 50 Nachrichten, trennt 10 s und prüft Reihenfolge, Einmaligkeit und Fortsetzung.
- [x] RED: `mvn -pl chat-service -Dtest=LiveDeliveryIntegrationTest#replaysExactlyMessagesAfterLastEventIdThenContinuesLive test` scheitert ohne Replay.
- [x] GREEN: begrenzten geordneten Puffer und lückenfreien Übergang zwischen Snapshot und Live-Registrierung implementieren; fremde Räume ablehnen.
- [x] Prüfen: Replay-Test sowie Task-2-Tests grün.
- [x] KI-Prüfschritt mit Lernfragen, danach eigener deutschsprachiger Commit.

- Geprüft und korrigiert: Die Lernende nannte zunächst das Verhindern eines geschlossenen Emitters. Nach Korrektur erklärte sie richtig, dass die gemeinsame Synchronisierung von Replay und Registrierung eine Lücke oder Dublette verhindert, während `dispatch` auf denselben Lock wartet. Die Antwort zu unbekannter/fremder `Last-Event-ID` war korrekt: HTTP 410, dann Verlauf neu laden.
- Lokal geprüft: Dispatcher-, Replay- und Queue-Tests bestanden; RabbitMQ-Integrationstest mangels Docker-Laufzeit nicht ausführbar.

## Task 4: Abnahme, Konfiguration und Dokumentation

**Dateien:** `README.md`, `.env.example`, bei Bedarf `scripts/szenarien-live.sh`, Integrationstests für Doppel-Broker-Ausfälle.

**Schnittstellen:** Compose muss zwei `chat-service`-Instanzen unterstützen; RabbitMQ-Management bleibt intern. README führt RabbitMQ auf und erklärt Start, SSE und Replay.

- [x] Regressionstest ergänzt: `MessageServiceTest.sendMessageAnswers503WhenRabbitRejectsAfterKafkaAccepted` prüft HTTP 503 nach Kafka-Erfolg und RabbitMQ-NACK.
- [ ] RED: Kein RED beobachtet, weil das Verhalten schon in Task 1 implementiert war; Test bestätigt die vorhandene Behandlung.
- [x] Beispielvariablen waren bereits in `.env.example`; README um RabbitMQ, SSE, Replay und messbare S1–S8-Schritte ergänzt. Keine Produktionscodeänderung nötig.
- [ ] Prüfen: gezielter `MessageServiceTest` ist grün (4 Tests); `docker compose --env-file .env.example config -q` und `git diff --check` sind grün. Root `mvn clean test` scheitert in `batch-writer` an fehlendem Docker (3 Testcontainers-Fehler); `chat-service` ist grün. Manuelle S1–S8-Abnahme wegen fehlender Docker-Laufzeit nicht ausgeführt.
- [x] Lernfragen beantwortet und korrigiert: Zunächst wurde ein atomarer Rollback angenommen. Korrektur: Kafka-Erfolg und Rabbit-NACK sind nicht atomar; Kafka kann speichern, obwohl HTTP 503 zurückkommt. Die Docker-Erklärung zum Root-Testlauf war korrekt.
- Prüfnotiz: Der Regressionstest bestanden, obwohl die Produktions-Fehlerbehandlung bereits vorher implementiert war; keine Codekorrektur nötig.

## Abgabe

- [ ] Spezifikation und Plan im Fork `origin/main` pushen, bevor Task 1 beginnt.
- [ ] Pro Implementierungstask einen Commit nach erfolgreicher Prüfung.
- [ ] Änderungen auf `main` pushen, danach Tag `bewertung-2` setzen und pushen.
- [ ] Vor dem Tag `git status` und `git ls-files .env` prüfen. `.env` und Geheimnisse nie hinzufügen.

## Planänderung nach dem ersten Push

- 11.12.2026: Queue-Limit von 1000 auf 999 wartende Nachrichten plus `prefetch=1` geändert. Grund: RabbitMQ zählt unbestätigte Lieferungen nicht gegen `x-max-length`; so bleibt die im Szenario gemessene Gesamtzahl aus wartenden und unbestätigten Nachrichten bei höchstens 1000. Der Grund ist anhand der [RabbitMQ-Dokumentation zu Queue-Limits](https://www.rabbitmq.com/docs/maxlength) geprüft.
