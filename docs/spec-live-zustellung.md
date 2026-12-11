# Spezifikation: Live-Zustellung

> KI-Entwurf auf Grundlage des Aufgaben-PDFs. Die Verfasserangabe ist bewusst transparent; dieser Text ist nicht eigenständig von der lernenden Person geschrieben.

## Zweck und Geltungsbereich

Der `chat-service` verteilt angenommene Nachrichten sofort per Server-Sent Events (SSE) an alle verbundenen Clients desselben Raums. Jede Service-Instanz erhält jede Nachricht unabhängig. PostgreSQL bleibt ausschliesslich Aufgabe des `batch-writer`; Kafka (`chat.persist`) bleibt dessen dauerhafter Eingang. RabbitMQ übernimmt zusätzlich den flüchtigen Live-Pfad. Räume anlegen, Login, Gateway und Oberflächen sind nicht Teil dieser Änderung.

## Nachrichtenvertrag

`POST /messages` und `/api/messages` akzeptieren unverändert `roomId`, `sender` und `text`. Der Service vergibt `id` (UUID) und `sentAt` (ISO-8601 UTC) und publiziert dasselbe JSON sowohl auf `chat.persist` (Kafka, Schlüssel `roomId`) als auch auf den konfigurierten RabbitMQ-Fanout-Exchange `chat.delivery` (Standardname). Die Live-Zustellung wartet auf Broker-Bestätigungen; bei Fehler antwortet der Endpunkt mit `503`, sonst mit `202` und der Nachricht. Die Doppel-Publikation über zwei Broker ist nicht atomar: bei einem Teilausfall kann eine Kopie bereits angenommen sein. Das ist im Log erkennbar und wird nicht als Exactly-once-Versprechen ausgegeben.

Der Austausch `chat.delivery` ist vom Typ `fanout`. Der Routing-Schlüssel wird ignoriert. Der RabbitMQ-Nachrichtenkörper ist exakt das Nachrichten-JSON, das auch auf `chat.persist` steht.

## Queue-Vertrag

Beim Start erzeugt jede `chat-service`-Instanz eine eigene Queue mit eindeutiger Instanz-ID und bindet sie an `chat.delivery`. Die Queue ist nicht dauerhaft, exklusiv für die Instanzverbindung und `auto-delete`: beim Herunterfahren oder Verbindungsverlust wird sie entfernt. Sie hat `x-max-length=999`, `x-overflow=drop-head` und Consumer-`prefetch=1`. RabbitMQ zählt unbestätigte Lieferungen nicht gegen `x-max-length`; damit bleiben höchstens 999 wartende plus eine unbestätigte Nachricht in der pausierten Queue. Bei voller Queue wird die älteste wartende Live-Kopie verworfen. Persistenzkopien auf Kafka sind davon unabhängig.

Ein RabbitMQ-Listener je Queue liest die Nachricht. Die Instanz legt sie in einen begrenzten Replay-Puffer und sendet sie an alle SSE-Verbindungen mit passender `roomId`. Nachrichten anderer Räume werden nie an diese Verbindung gesendet.

## SSE und Wiederverbindung

`GET /stream?roomId=<UUID>` antwortet mit `Content-Type: text/event-stream`. Jede SSE-Nachricht hat `id: <message UUID>` und `data: <Nachrichten-JSON>`, gefolgt von einer Leerzeile.

Der Service hält pro Instanz einen begrenzten, geordneten Replay-Puffer mit mindestens den letzten 5000 Live-Nachrichten insgesamt. Bei einer Wiederverbindung mit `Last-Event-ID` werden für denselben Raum die nachfolgenden gepufferten Nachrichten genau einmal und in Empfangsreihenfolge wiederholt; danach läuft die Live-Zustellung weiter. Der Replay-Puffer ist flüchtig und instanzgebunden. Ist die ID nicht mehr im Puffer, antwortet der Service vor Beginn des SSE-Streams mit `410 Gone`, statt still eine vollständige Wiederholung zu versprechen. Ein Client kann dann den gespeicherten Verlauf über `GET /messages` laden.

Die Anmeldung einer SSE-Verbindung und das Umschalten von Replay auf Live müssen ohne Lücke und ohne doppelte Ereignisse erfolgen. Beim Schliessen der Verbindung wird der Emitter aus der Registry entfernt.

## Fehlerverhalten und Abnahme

Alle Zeitgrenzen sind Obergrenzen aus dem Bewertungsauftrag. Die Tests laufen in der angegebenen Reihenfolge auf demselben Compose-Stack, ohne veröffentlichte Ports.

| Szenario | Messbares Kriterium | Messung |
|---|---|---|
| S1 | `mvn clean test` im Root ist in einem Lauf grün; Integrationstests verwenden echte RabbitMQ- und Kafka-Broker. | `mvn clean test` |
| S2 | Frischer Stack startet mit `.env.example`; kein Dienst veröffentlicht einen Host-Port. | `cp .env.example .env && docker compose up -d --build`; `docker compose ps` und `docker compose config` |
| S3 | Bei zwei Service-Instanzen erhalten zwei Raum-A-Clients je 400 eindeutige Ereignisse genau einmal und pro Absender in Reihenfolge; Raum B erhält null. | Zwei Instanzen mit `--scale chat-service=2`; je 200 POSTs an jede Instanz; SSE-IDs und JSON zählen |
| S4 | Zwei Instanzen haben je eine Queue und einen Consumer; nach Skalierung auf eins ist die entfernte Queue spätestens nach 30 s weg. Kafka-Topics bleiben bestehen. | RabbitMQ-Management-API/CLI und `docker compose ps` vor und nach `--scale chat-service=1` |
| S5 | Bei gestopptem `batch-writer` und PostgreSQL erscheinen 100 Nachrichten innerhalb 5 s live; nach Neustart stehen alle 100 in PostgreSQL. | SSE-Zähler; danach `SELECT count(*)` |
| S6 | Eine pausierte Instanz hat höchstens 1000 Queue-Einträge insgesamt (999 wartend, höchstens 1 unbestätigt); die aktive Instanz zeigt alle 5000; nach Resume empfängt die pausierte Instanz neue Nachrichten. | `messages_ready` und `messages_unacknowledged` über RabbitMQ-Management-API/CLI; zwei SSE-Clients |
| S7 | Nach einer empfangenen ID, 50 weiteren Nachrichten und 10 s Trennung liefert `Last-Event-ID` genau die 50 fehlenden in Reihenfolge, danach Live-Ereignisse ohne Duplikat. | SSE-Integrationstest mit echtem RabbitMQ |
| S8 | Kein `container_name` beim `chat-service`, keine Java-Streams, Kommentar über jeder Klasse und Methode, keine `.env` im Git. | Quelltext-Scan und `git ls-files .env` |

## Belege und Grenzen

Die HTTP- und Queue-Verträge werden durch Integrationstests gegen echte Broker geprüft. S3 und S7 erhalten eigene Integrationstests im `chat-service`. Compose-Szenarien S2, S4, S5 und S6 werden zusätzlich in der Abnahmeliste dokumentiert. Die Queue-Grenze gilt nur für den RabbitMQ-Live-Pfad; sie begrenzt nicht Kafka oder den Datenbank-Schreibpfad.
