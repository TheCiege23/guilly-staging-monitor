# Guilly season check

Once a day (about 4:37 AM Eastern) this checks out the current `main` of `allfantasy-v2-main` and plays whole
Guilly seasons on it against a throwaway database: league creation, the draft room, every weekly chop, double
and triple chops, pause weeks and one champion, in all seven sports. It then runs the chop-week tests: reruns,
ties, undo, FAAB and trades.

It needs no secrets, calls no provider and touches no real or staging data. A failure sends GitHub's own email
and nothing else. The tests live in the app: `__tests__/guillotine/season-sim-db.test.ts` and
`__tests__/guillotine/chop-week-db.test.ts`.

## What it replaced (2026-12-27)

A bundle of the app's October code, run every six hours against a staging database that nothing else kept
current. It failed on missing staging stats and on its own erased progress, never on a Guilly bug, and sent up
to three emails a time. What this no longer covers is live provider feeds; the app's own cron checks watch those.
