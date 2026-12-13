# RustyDropper

Et lite verktøy for å måle tap av UDP-pakker, bygget som iperf med en klient og en server. Det sender en jevn strøm av UDP-pakker, for eksempel med samme intensitet som en RTP-strøm, og måler tap, tap på rad (burst), pakker i feil rekkefølge, duplikater, jitter og utfall. Det kan kjøre i flere døgn med logging til fil.

*Made By Ravelund*

## Bruk

```sh
# Mottaker
rustydropper server --port 5004 --log-dir ./logs

# Sender: G.711-lignende tale i 72 timer, merket som EF
rustydropper client 10.0.0.5 --port 5004 --profile g711 --duration 72h --dscp 46

# Reverse: serveren sender og klienten måler
rustydropper client 10.0.0.5 --profile video4m --reverse

# Egen rate
rustydropper client 10.0.0.5 --pps 1000 --size 1200
rustydropper client 10.0.0.5 --bitrate 2M --size 1200
```

Klienten viser live statistikk i begge modusene. I vanlig modus kommer tallene fra serverens rapporter. I reverse-modus måler klienten selv.

| Profil | pps | UDP-nyttelast |
|---|---|---|
| g711 (standard) | 50 | 172 B |
| g729 | 50 | 32 B |
| opus | 50 | 132 B |
| video1m | 104 | 1200 B |
| video4m | 417 | 1200 B |

Viktige valg: `-i/--interval` (konsollintervall, 1s), `--log-interval` (10s), `--outage` (500ms), `--peer-timeout` (30s), `-q/--quiet`. Varigheter skrives som `500ms`, `30s`, `10m`, `72h`, `3d`. `0` betyr at testen går til du trykker Ctrl+C. Første Ctrl+C avslutter ryddig og viser sammendrag. Andre Ctrl+C avbryter med en gang.

## Logger

Med `--log-dir` skrives disse filene (rotert ved midnatt UTC, flushet for hver linje):

- `rustydropper-<rolle>-intervals-ÅÅÅÅ-MM-DD.csv`: én rad per loggintervall, med både intervall og totaler
- `rustydropper-<rolle>-events-ÅÅÅÅ-MM-DD.log`: utfall, sesjonsstart og -slutt, restarter og sammendrag

## Hva tallene betyr

- **lost**: sekvensnumre som aldri kom. Hull vises med en gang. Kommer pakken likevel innenfor omrokkeringsvinduet (cirka 0,5 s med pakker), telles den som *reordered* og ikke som tapt.
- **burst / burst lengths**: lengden på sammenhengende tap. Histogrammet blir endelig når vinduet har passert.
- **late**: pakker som kom etter at vinduet hadde passert. De er allerede telt som tapt, siden de er for sene for sanntidsmedia.
- **jitter**: interarrival jitter etter RFC 3550. Krever ikke synkroniserte klokker.
- **outages**: perioder uten pakker som varer lenger enn `--outage`, logget med varighet og hvilke sekvensnumre som manglet.
- **rtt**: tur–retur-tid, målt med keepalive og rapport.

## Robusthet

Kontrollprotokollen går ut fra at alle pakker kan forsvinne:

- HELLO og BYE sendes på nytt til de blir bekreftet.
- Rapportene inneholder totaler, så det gjør ikke noe om en rapport forsvinner.
- En sesjon kan opprettes fra hvilken som helst pakke, også etter at serveren har startet på nytt. I reverse-modus fortsetter serveren fra sekvensnummeret klienten har kommet til.
- I reverse-modus slutter serveren å sende hvis den ikke har hørt fra klienten på `--peer-timeout`.
- Tap helt på slutten av testen telles ved hjelp av senderens tall i BYE. Kommer ingen BYE frem, står det i sammendraget at slutten av strømmen ikke er bekreftet.
- Sesjoner kjennes igjen på sesjons-ID og ikke på adresse. Hvis NAT gir klienten en ny port etter et utfall, fortsetter tellingen.

### Begrensninger

- I reverse-modus slutter serveren å sende etter `--peer-timeout` uten svar fra klienten. Et utfall som varer lenger, telles derfor bare som tap for de første `--peer-timeout` sekundene. Resten logges som et utfall der senderen sto stille. Øk `--peer-timeout` hvis du venter lange brudd.
- En sesjon uten trafikk i `--session-timeout` (standard 24h) avsluttes. Data som kommer etter det, starter en ny sesjon.
- Kontrollprotokollen har ingen autentisering. Serveren sender i reverse-modus til den adressen forespørselen kom fra, så en forfalsket forespørsel kan få den til å sende til en annen adresse. `--max-reverse-mbps` (standard 100, 0 = ingen reverse) begrenser hvor mye. Ikke eksponer serveren mot internett.
- Skjulte testvalg for å verifisere målingene: `--inject-drop/--inject-dup/--inject-swap N` (sender) og `--inject-rx-drop PROSENT` (mottak, også kontrollpakker).

## Bygging

```sh
cargo build --release                                   # Linux
cargo build --release --target x86_64-pc-windows-gnu    # Windows (krever mingw-w64)
cargo test
```

Merknader om Windows:

- Timeroppløsningen settes til 1 ms (`timeBeginPeriod`), slik at pacingen holder takten.
- `SIO_UDP_CONNRESET` er slått av, så programmet ikke stopper når motparten startes på nytt.
- Windows ignorerer vanligvis DSCP som settes av programmer. Bruk en QoS-policy (`New-NetQosPolicy`) og sjekk merkingen med en pakkefangst.

Linux begrenser mottaksbufferen til `net.core.rmem_max`. Ved høye rater bør den økes, for eksempel med `sysctl -w net.core.rmem_max=8388608`.

## Lisens

MIT, se [LICENSE](LICENSE).
