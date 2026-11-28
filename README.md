# helse-vedtaksfeed

![Bygg og deploy](https://github.com/navikt/helse-vedtaksfeed/actions/workflows/main.yml/badge.svg)

Formidler utbetalte og annullerte sykepenger fra Spleis til Infotrygd. Infotrygd leser dem som en feed med løpende sekvensnummer.

## Hva appen gjør

- Lytter på utbetalinger og revurderinger som er utbetalt, og på annulleringer, og legger dem i rekkefølge på en egen Kafka-topic.
- Gir Infotrygd en HTTP-feed fra topicen. Infotrygd sier hvilket sekvensnummer den leste sist, og får de neste elementene.

## Integrasjoner

- **Mottar** `utbetaling_utbetalt` og `utbetaling_annullert` fra Spleis på rapiden.
- **Henter** fødselsnummer og aktør-id fra Speed når Infotrygd leser feeden.
- **Sender** elementene til topicen `tbd.infotrygd.vedtaksfeed.v1`, som bare vedtaksfeed bruker.
- **Svarer** Infotrygd på `/feed`. Infotrygd kaller gjennom `infotrygd-feed-proxy` (team familie) og `infotrygd-feed-proxy-v2` (Infotrygd) i FSS.

## Henvendelser

Spørsmål knyttet til koden eller prosjektet kan stilles som issues her på GitHub.

### For NAV-ansatte

Interne henvendelser kan sendes via Slack i kanalen [#helseytelser](https://nav-it.slack.com/archives/CD1KVMPJ6).
