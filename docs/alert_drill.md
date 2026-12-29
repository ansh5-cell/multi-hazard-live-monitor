# Alert drill results

`python -m tools.alert_drill` answers one question: **if the processor died, how long until
somebody could know?** It stops the processor, sends 500 test events that now have to wait,
and asks Prometheus every second which alerts are firing. Then it starts the processor again,
times the recovery, checks that no event was lost, and deletes the test events.

## Latest run (on a MacBook Air, with the live feeds)

Run `1229195416` on 2026-12-29 19:58 UTC. Result: **PASS**.

The processor was stopped, and 500 test events were sent while it was down.

| Check | Expected | Actual | Result |
|---|---:|---:|---|
| ServiceDown fired | within 120 s | 88 s | ✅ PASS |
| ConsumerLagHigh fired | within 270 s | 223 s | ✅ PASS |
| Backlog processed | within 120 s | 3 s | ✅ PASS |
| ServiceDown cleared | within 120 s | 29 s | ✅ PASS |
| ConsumerLagHigh cleared | within 180 s | 45 s | ✅ PASS |
| Test events stored (none lost) | 500 | 500 | ✅ PASS |

Times for "fired" count from the moment the processor stopped. Times for "processed"
and "cleared" count from the moment it was started again.

## Where the time goes

**ServiceDown** waits 1 minute on purpose, so a quick restart does not raise an alarm. On top
of that come up to 15 seconds until Prometheus next visits the service, and up to 15 more
until it next checks the rules.

**ConsumerLagHigh** waits 3 minutes on purpose, because the lag jumps for a moment after every
restart. Redpanda's own lag measurement adds up to 15 more seconds.

Faster alerts are possible with shorter waits, but they would also fire for problems that fix
themselves. For this pipeline a minute or two of warning time is a good trade: nothing is
lost while the processor is down, because Redpanda keeps the messages.

## What the drill found

The first run outside the development container **failed: neither alert ever fired.** The
pipeline was fine and lost nothing, but nobody would have been told that it was down.

Why: Prometheus reads its settings when it starts. The alert rules arrived later, in a file,
and `docker compose up -d` does not restart a container when only a file it reads has changed.
So Prometheus kept running without any rules, and the health page showed "no alerts", which
looked like good news. The rule tests could not catch this, because the rules were correct.
They were just never loaded.

Fix: Prometheus now runs with `--config.auto-reload`, which picks up changed files within 30
seconds. The drill also checks first that the rules are loaded, and says so if they are not.

## What the drill does not prove

It tests one failure, a stopped processor, and the two alerts it causes. The other three
alerts are tested with invented numbers in `monitoring/alerts_test.yml`. And the alerts only
show on a page: a real team would also send them to a phone or a chat.
